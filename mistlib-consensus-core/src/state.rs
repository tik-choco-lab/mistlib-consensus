//! Pure synchronous Raft core. Drivers persist storage and application
//! effects before transmitting the corresponding acknowledgements.

use crate::message::{LogEntry, RaftMessage};
use crate::storage::{RaftMembership, RaftSnapshot, RaftStorage};
use bincode::Options;
use mistlib_core::types::NodeId;
use std::collections::{HashMap, HashSet};
use std::sync::Arc;

const MEMBERSHIP_PREFIX: &[u8] = b"\0mistlib-raft-membership-v1\0";
const MAX_SNAPSHOT_BYTES: usize = 64 * 1024 * 1024;
const MAX_APPEND_ENTRIES: usize = 128;
/// Learners in one membership: 64, unless the evaluation-only
/// `raft-eval-learners` feature raises it.
pub const MAX_LEARNERS: usize = if cfg!(feature = "raft-eval-learners") {
    9_999
} else {
    64
};
const MAX_APPEND_BYTES: usize = 1024 * 1024;
/// Bytes of the entry a new leader adds that are sent at once and then with
/// each heartbeat. It lists every member, so sending it to everyone in a large
/// cluster could delay heartbeats beyond the election timeout.
const TERM_START_BYTES: usize = 16 * 1024;
/// With so many peers that this is more, it may be as much as the heartbeats
/// themselves take, which are about this long. Otherwise the last learners of
/// 1,000 nodes would wait for most of a minute.
const HEARTBEAT_BYTES: usize = 64;
/// Heartbeats a new leader waits for a proposal if the entry exceeds that.
const TERM_START_TICKS: u32 = 10;
/// Heartbeats without an answer before entries or a snapshot are sent again.
/// The wait doubles with every further attempt, up to the maximum, and starts
/// at twice the time the last exchange took.
const RESEND_TICKS: u32 = 3;
const MAX_RESEND_TICKS: u32 = 16;
/// A follower that answers after this many silent heartbeats was away, and
/// what was in flight is taken for lost.
const SILENT_TICKS: u32 = 2;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Role {
    Follower,
    Candidate,
    Leader,
}

#[derive(Debug, Clone)]
pub enum Event {
    Message {
        from: NodeId,
        msg: RaftMessage,
    },
    ElectionTimeout,
    HeartbeatTimeout,
    ClientPropose {
        command: Vec<u8>,
    },
    /// Compatibility alias: add a nonvoting learner through the log.
    AddPeer {
        peer: NodeId,
    },
    /// Compatibility alias: request a replicated membership change.
    RemovePeer {
        peer: NodeId,
    },
    CompactSnapshot {
        index: u64,
        data: Vec<u8>,
    },
    AddLearner {
        peer: NodeId,
    },
    ChangeMembership {
        voters: Vec<NodeId>,
        learners: Vec<NodeId>,
    },
}

/// `MembershipChanged` reports every committed membership entry. A new leader
/// may repeat the current membership, so nothing may have changed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Output {
    SendMessage { to: NodeId, msg: RaftMessage },
    ApplyCommitted { entries: Vec<LogEntry> },
    BecameLeader,
    BecameFollower,
    ResetElectionTimer,
    ResetHeartbeatTimer,
    Proposed { index: u64 },
    ProposeRejected { leader_hint: Option<NodeId> },
    InstallSnapshot { snapshot: RaftSnapshot },
    SnapshotCompacted { index: u64 },
    SnapshotRejected,
    MembershipChanged { membership: RaftMembership },
    MembershipRejected,
}

/// An append with entries, a probe or a snapshot that was not answered yet.
#[derive(Debug)]
struct InFlight {
    /// An acknowledgement up to this index completes the exchange.
    last: u64,
    snapshot: bool,
    /// Heartbeats since it was first sent.
    age: u32,
    /// The age at which it is sent again.
    resend_at: u32,
}

/// Limits a follower to one exchange at a time. Heartbeats in between carry
/// no entries, and their answers do not start another exchange.
#[derive(Debug, Default)]
struct Flow {
    in_flight: Option<InFlight>,
    /// Heartbeats the last completed exchange took.
    last_age: u32,
    /// Heartbeats since the follower was last heard.
    silent_ticks: u32,
    /// The follower sends `AppendEntriesConflict`, which names the rejected
    /// append, so its plain rejections can be ignored.
    sends_conflicts: bool,
    /// `prev_log_index` of the append behind the last plain rejection.
    rejected_prev: Option<u64>,
    /// The follower does not get the log from `term_start` on yet.
    held_back: bool,
}

pub struct RaftState<S: RaftStorage> {
    pub id: NodeId,
    /// All replication destinations, including nonvoting learners.
    pub peers: HashSet<NodeId>,
    pub membership: RaftMembership,
    pub role: Role,
    pub storage: S,
    pub commit_index: u64,
    pub last_applied: u64,
    pub leader_id: Option<NodeId>,
    genesis: RaftMembership,
    votes_received: HashSet<NodeId>,
    next_index: HashMap<NodeId, u64>,
    match_index: HashMap<NodeId, u64>,
    acknowledged: HashSet<NodeId>,
    flows: HashMap<NodeId, Flow>,
    /// Peers whose flow is held back, the next one to be released last.
    held_back: Vec<NodeId>,
    term_start: u64,
    /// Heartbeats until the entry is added, if that was put off.
    term_start_ticks: u32,
    ephemeral: bool,
}

pub fn valid_membership(m: &RaftMembership) -> bool {
    fn unique(v: &[NodeId]) -> bool {
        !v.is_empty()
            && v.len() <= 64
            && v.iter().all(|id| !id.0.is_empty() && id.0.len() <= 128)
            && v.iter().collect::<HashSet<_>>().len() == v.len()
    }
    unique(&m.voters)
        && m.joint_voters.as_ref().is_none_or(|v| unique(v))
        && m.learners.len() <= MAX_LEARNERS
        && m.learners.iter().collect::<HashSet<_>>().len() == m.learners.len()
        && m.learners.iter().all(|id| {
            !id.0.is_empty()
                && id.0.len() <= 128
                && !m.voters.contains(id)
                && !m.joint_voters.as_ref().is_some_and(|v| v.contains(id))
        })
}

fn membership_command(m: &RaftMembership) -> Vec<u8> {
    let mut bytes = MEMBERSHIP_PREFIX.to_vec();
    bytes.extend(bincode::serialize(m).expect("membership serialization"));
    bytes
}

pub fn decode_membership(command: &[u8]) -> Option<RaftMembership> {
    let payload = command.strip_prefix(MEMBERSHIP_PREFIX)?;
    if payload.len() > 1024 * 1024 {
        return None;
    }
    let m = bincode::DefaultOptions::new()
        .with_fixint_encoding()
        .with_limit(1024 * 1024)
        .reject_trailing_bytes()
        .deserialize(payload)
        .ok()?;
    valid_membership(&m).then_some(m)
}

impl<S: RaftStorage> RaftState<S> {
    pub fn new(id: NodeId, peers: Vec<NodeId>, storage: S) -> Self {
        let mut voters: Vec<_> = peers
            .into_iter()
            .chain(std::iter::once(id.clone()))
            .collect::<HashSet<_>>()
            .into_iter()
            .collect();
        voters.sort_by(|a, b| a.0.cmp(&b.0));
        let genesis = RaftMembership {
            voters,
            joint_voters: None,
            learners: Vec::new(),
        };
        Self::with_membership(id, genesis, storage).expect("valid initial membership")
    }

    /// Initial configuration is operator supplied, and must remain immutable
    /// across restarts. It may contain this node only as a learner.
    pub fn with_membership(id: NodeId, genesis: RaftMembership, storage: S) -> Option<Self> {
        if !valid_membership(&genesis) || genesis.joint_voters.is_some() {
            return None;
        }
        if storage.snapshot().is_some_and(|snapshot| {
            snapshot
                .membership
                .as_ref()
                .is_some_and(|m| !valid_membership(m))
        }) || storage.log().iter().any(|entry| {
            entry.command.starts_with(MEMBERSHIP_PREFIX)
                && decode_membership(&entry.command).is_none()
        }) {
            return None;
        }
        let boundary = storage.snapshot().map_or(0, |s| s.last_included_index);
        let mut state = Self {
            id,
            peers: HashSet::new(),
            membership: genesis.clone(),
            genesis,
            role: Role::Follower,
            storage,
            commit_index: boundary,
            last_applied: boundary,
            leader_id: None,
            votes_received: HashSet::new(),
            next_index: HashMap::new(),
            match_index: HashMap::new(),
            acknowledged: HashSet::new(),
            flows: HashMap::new(),
            held_back: Vec::new(),
            term_start: 0,
            term_start_ticks: 0,
            ephemeral: false,
        };
        state.refresh_membership();
        Some(state)
    }

    pub fn current_term(&self) -> u64 {
        self.storage.current_term()
    }

    pub fn committed_membership(&self) -> RaftMembership {
        self.config_at(self.commit_index)
    }

    pub fn accepts_peer(&self, peer: &NodeId) -> bool {
        if self.peers.contains(peer) {
            return true;
        }
        let committed = self.committed_membership();
        committed.voters.contains(peer)
            || committed
                .joint_voters
                .as_ref()
                .is_some_and(|v| v.contains(peer))
            || committed.learners.contains(peer)
    }

    pub fn matched_index(&self, peer: &NodeId) -> u64 {
        if peer == &self.id {
            self.storage.last_log_index()
        } else {
            self.match_index.get(peer).copied().unwrap_or(0)
        }
    }

    fn config_at(&self, index: u64) -> RaftMembership {
        let mut config = self
            .storage
            .snapshot()
            .and_then(|s| s.membership)
            .unwrap_or_else(|| self.genesis.clone());
        for entry in self.storage.log().iter().take_while(|e| e.index <= index) {
            if let Some(m) = decode_membership(&entry.command) {
                config = m;
            }
        }
        config
    }

    fn refresh_membership(&mut self) {
        self.membership = self.config_at(self.storage.last_log_index());
        let mut peers: HashSet<_> = self
            .membership
            .voters
            .iter()
            .chain(self.membership.joint_voters.iter().flatten())
            .chain(self.membership.learners.iter())
            .cloned()
            .collect();
        peers.remove(&self.id);
        self.next_index.retain(|p, _| peers.contains(p));
        self.match_index.retain(|p, _| peers.contains(p));
        self.acknowledged.retain(|p| peers.contains(p));
        self.flows.retain(|p, _| peers.contains(p));
        self.held_back.retain(|p| peers.contains(p));
        for peer in &peers {
            self.next_index.entry(peer.clone()).or_insert(1);
            self.match_index.entry(peer.clone()).or_insert(0);
        }
        self.peers = peers;
    }

    fn voter(&self, id: &NodeId) -> bool {
        self.membership.voters.contains(id)
            || self
                .membership
                .joint_voters
                .as_ref()
                .is_some_and(|v| v.contains(id))
    }

    fn quorum(&self, acked: impl Fn(&NodeId) -> bool) -> bool {
        let majority = |v: &[NodeId]| v.iter().filter(|id| acked(id)).count() > v.len() / 2;
        majority(&self.membership.voters)
            && self
                .membership
                .joint_voters
                .as_ref()
                .is_none_or(|v| majority(v))
    }

    fn become_follower(&mut self, term: u64, out: &mut Vec<Output>) {
        let was_leader = self.role == Role::Leader;
        if term > self.storage.current_term() {
            self.storage.set_term_and_vote(term, None);
            self.leader_id = None;
        }
        self.role = Role::Follower;
        self.votes_received.clear();
        self.next_index.clear();
        self.match_index.clear();
        self.acknowledged.clear();
        self.flows.clear();
        self.held_back.clear();
        if was_leader {
            out.push(Output::BecameFollower);
        }
    }

    fn become_candidate(&mut self, out: &mut Vec<Output>) {
        if !self.voter(&self.id) {
            out.push(Output::ResetElectionTimer);
            return;
        }
        let new_term = self.current_term().saturating_add(1);
        self.storage
            .set_term_and_vote(new_term, Some(self.id.clone()));
        self.role = Role::Candidate;
        self.leader_id = None;
        self.votes_received.clear();
        self.votes_received.insert(self.id.clone());
        out.push(Output::ResetElectionTimer);
        for peer in self.peers.iter().filter(|p| self.voter(p)) {
            out.push(Output::SendMessage {
                to: peer.clone(),
                msg: RaftMessage::RequestVote {
                    term: new_term,
                    candidate_id: self.id.clone(),
                    last_log_index: self.storage.last_log_index(),
                    last_log_term: self.storage.last_log_term(),
                },
            });
        }
        if self.quorum(|id| self.votes_received.contains(id)) {
            self.become_leader(out);
        }
    }

    fn become_leader(&mut self, out: &mut Vec<Output>) {
        self.role = Role::Leader;
        self.leader_id = Some(self.id.clone());
        self.votes_received.clear();
        let next = self.storage.last_log_index() + 1;
        self.next_index.clear();
        self.match_index.clear();
        self.acknowledged.clear();
        self.flows.clear();
        for peer in &self.peers {
            self.next_index.insert(peer.clone(), next);
            self.match_index.insert(peer.clone(), 0);
        }
        out.push(Output::BecameLeader);
        out.push(Output::ResetHeartbeatTimer);
        self.held_back.clear();
        self.term_start_ticks = 0;
        self.append_term_start(true);
        self.send_append_entries_to_all(out);
        self.advance_leader_commit_index(out);
        self.finish_joint_if_committed(out);
    }

    /// A leader can only commit entries of earlier terms together with one of
    /// its own, so it adds one if it may have inherited uncommitted entries.
    /// Repeating the current membership changes nothing, and followers of any
    /// version that knows membership entries keep it from the application.
    ///
    /// The entry lists every member. If sending it to all of them is much, a
    /// proposal may still come first and make it unnecessary.
    fn append_term_start(&mut self, may_wait: bool) {
        let last = self.storage.last_log_index();
        if last <= self.commit_index || self.storage.last_log_term() == self.current_term() {
            return;
        }
        let command = membership_command(&self.membership);
        // Thousands of learners with long names exceed what followers accept.
        if decode_membership(&command).is_none() {
            return;
        }
        if may_wait && command.len() * self.peers.len() > self.term_start_budget() {
            self.term_start_ticks = TERM_START_TICKS;
            return;
        }
        let entry = LogEntry {
            term: self.current_term(),
            index: last + 1,
            command,
        };
        self.storage.append_entries(last + 1, vec![entry]);
        self.term_start = last + 1;
        self.held_back = self.peers.iter().cloned().collect();
        // Voters go first, since they decide when it is committed.
        let membership = &self.membership;
        self.held_back
            .sort_by_cached_key(|p| !membership.learners.contains(p));
        for peer in &self.held_back {
            self.flows.entry(peer.clone()).or_default().held_back = true;
        }
        self.release_held_back();
    }

    fn term_start_budget(&self) -> usize {
        TERM_START_BYTES.max(self.peers.len() * HEARTBEAT_BYTES)
    }

    /// Lets the next peers have the log from `term_start` on.
    fn release_held_back(&mut self) {
        if self.held_back.is_empty() {
            return;
        }
        let size = self
            .storage
            .entries_range(self.term_start, 1, usize::MAX)
            .first()
            .map_or(1, |e| e.command.len().max(1));
        let count = (self.term_start_budget() / size).max(1);
        let rest = self.held_back.len().saturating_sub(count);
        for peer in self.held_back.drain(rest..) {
            if let Some(flow) = self.flows.get_mut(&peer) {
                flow.held_back = false;
            }
        }
    }

    /// The last index that may be sent to `peer` now.
    fn send_limit(&self, peer: &NodeId) -> u64 {
        if self.flows.get(peer).is_some_and(|f| f.held_back) {
            self.term_start - 1
        } else {
            self.storage.last_log_index()
        }
    }

    /// Sends what is new to every follower that has nothing in flight. The
    /// others get it once they answer. A new leader's first append counts too,
    /// so that further entries go out only where the logs are known to match.
    fn send_append_entries_to_all(&mut self, out: &mut Vec<Output>) {
        let idle: Vec<_> = self
            .peers
            .iter()
            .filter(|p| {
                let flow = self.flows.get(p);
                flow.is_none_or(|f| f.in_flight.is_none() && !f.held_back)
            })
            .cloned()
            .collect();
        for peer in idle {
            self.start_exchange(&peer, out);
        }
    }

    /// Starts the next exchange if there is something left to send.
    fn send_pending(&mut self, peer: &NodeId, out: &mut Vec<Output>) {
        let idle = self.flows.get(peer).is_none_or(|f| f.in_flight.is_none());
        let next = self.next_index.get(peer).copied();
        if idle && next.is_some_and(|n| n <= self.send_limit(peer)) {
            self.start_exchange(peer, out);
        }
    }

    fn heartbeat(&mut self, out: &mut Vec<Output>) {
        let compacted = self.storage.snapshot().map_or(0, |s| s.last_included_index);
        self.release_held_back();
        let mut added = false;
        if self.term_start_ticks > 0 {
            self.term_start_ticks -= 1;
            if self.term_start_ticks == 0 {
                self.append_term_start(false);
                added = true;
            }
        }
        for peer in self.peers.clone() {
            let next = self.next_index.get(&peer).copied().unwrap_or(1);
            let flow = self.flows.entry(peer.clone()).or_default();
            flow.silent_ticks = flow.silent_ticks.saturating_add(1);
            // Nothing in this term shows that the follower has the entries
            // that were compacted meanwhile, so it needs the snapshot.
            let lagging = next <= compacted && !self.acknowledged.contains(&peer);
            let Some(in_flight) = flow.in_flight.as_mut().filter(|f| f.snapshot || !lagging) else {
                self.start_exchange(&peer, out);
                continue;
            };
            in_flight.age = in_flight.age.saturating_add(1);
            if in_flight.age >= in_flight.resend_at {
                let wait = in_flight.age.clamp(RESEND_TICKS, MAX_RESEND_TICKS);
                in_flight.resend_at = in_flight.age.saturating_add(wait);
                self.resend(&peer, out);
            } else {
                out.push(self.empty_append_for(&peer));
            }
        }
        if added {
            // A single voter needs no answer to commit.
            self.advance_leader_commit_index(out);
        }
    }

    /// Replaces whatever is in flight to `peer`.
    fn start_exchange(&mut self, peer: &NodeId, out: &mut Vec<Output>) {
        let output = self.append_entries_for(peer, u64::MAX);
        let in_flight = match &output {
            Output::SendMessage {
                msg: RaftMessage::InstallSnapshot { snapshot, .. },
                ..
            } => Some((snapshot.last_included_index, true)),
            Output::SendMessage {
                msg:
                    RaftMessage::AppendEntries {
                        prev_log_index,
                        entries,
                        ..
                    },
                ..
            } => {
                let last = entries.last().map_or(*prev_log_index, |e| e.index);
                // Without anything to confirm it is a plain heartbeat.
                (!entries.is_empty() || last > self.matched_index(peer)).then_some((last, false))
            }
            _ => None,
        };
        let flow = self.flows.entry(peer.clone()).or_default();
        flow.in_flight = in_flight.map(|(last, snapshot)| InFlight {
            last,
            snapshot,
            age: 0,
            resend_at: (flow.last_age * 2).clamp(RESEND_TICKS, MAX_RESEND_TICKS),
        });
        out.push(output);
    }

    /// Sends the same range again. With newer entries in it, the answers to
    /// both copies could each start another exchange.
    fn resend(&mut self, peer: &NodeId, out: &mut Vec<Output>) {
        let Some(last) = self
            .flows
            .get(peer)
            .and_then(|f| f.in_flight.as_ref())
            .map(|f| f.last)
        else {
            return;
        };
        let output = self.append_entries_for(peer, last);
        if let Some(in_flight) = self
            .flows
            .get_mut(peer)
            .and_then(|flow| flow.in_flight.as_mut())
        {
            // The log may have been compacted since.
            if let Output::SendMessage {
                msg: RaftMessage::InstallSnapshot { snapshot, .. },
                ..
            } = &output
            {
                in_flight.last = snapshot.last_included_index;
                in_flight.snapshot = true;
            }
        }
        out.push(output);
    }

    /// A heartbeat for a follower that still has to answer an append.
    fn empty_append_for(&self, peer: &NodeId) -> Output {
        let mut prev_log_index = self.next_index.get(peer).map_or(0, |n| n.saturating_sub(1));
        let prev_log_term = self.storage.term_at(prev_log_index).unwrap_or_else(|| {
            let snapshot = self.storage.snapshot();
            prev_log_index = snapshot.as_ref().map_or(0, |s| s.last_included_index);
            snapshot.map_or(0, |s| s.last_included_term)
        });
        Output::SendMessage {
            to: peer.clone(),
            msg: RaftMessage::AppendEntries {
                term: self.current_term(),
                leader_id: self.id.clone(),
                prev_log_index,
                prev_log_term,
                entries: Vec::new(),
                // Older followers lower their commit index if it says more
                // than the append covers.
                leader_commit: self.commit_index.min(prev_log_index),
            },
        }
    }

    /// The next append or snapshot for `peer`, with entries up to `last`.
    fn append_entries_for(&self, peer: &NodeId, last: u64) -> Output {
        let next = self.next_index.get(peer).copied().unwrap_or(1);
        if let Some(snapshot) = self.storage.snapshot() {
            if next <= snapshot.last_included_index {
                return Output::SendMessage {
                    to: peer.clone(),
                    msg: RaftMessage::InstallSnapshot {
                        term: self.current_term(),
                        leader_id: self.id.clone(),
                        snapshot,
                    },
                };
            }
        }
        let prev_log_index = next.saturating_sub(1);
        let mut entries = self
            .storage
            .entries_range(next, MAX_APPEND_ENTRIES, MAX_APPEND_BYTES);
        let last = last.min(self.send_limit(peer));
        entries.retain(|e| e.index <= last);
        Output::SendMessage {
            to: peer.clone(),
            msg: RaftMessage::AppendEntries {
                term: self.current_term(),
                leader_id: self.id.clone(),
                prev_log_index,
                prev_log_term: self.storage.term_at(prev_log_index).unwrap_or(0),
                entries,
                leader_commit: self.commit_index,
            },
        }
    }

    fn maybe_apply_committed(&mut self, out: &mut Vec<Output>) {
        if self.commit_index <= self.last_applied {
            return;
        }
        let entries: Vec<_> = self
            .storage
            .entries_from(self.last_applied + 1)
            .into_iter()
            .take_while(|e| e.index <= self.commit_index)
            .collect();
        if let Some(last) = entries.last() {
            self.last_applied = last.index;
        }
        for entry in &entries {
            if let Some(m) = decode_membership(&entry.command) {
                out.push(Output::MembershipChanged { membership: m });
            }
        }
        let entries: Vec<_> = entries
            .into_iter()
            .filter(|e| decode_membership(&e.command).is_none())
            .collect();
        if !entries.is_empty() {
            out.push(Output::ApplyCommitted { entries });
        }
    }

    fn advance_leader_commit_index(&mut self, out: &mut Vec<Output>) {
        let mut indices: Vec<_> = self
            .match_index
            .values()
            .copied()
            .chain(std::iter::once(self.storage.last_log_index()))
            .collect();
        indices.sort_unstable_by(|a, b| b.cmp(a));
        indices.dedup();
        for index in indices {
            if index <= self.commit_index {
                break;
            }
            if self.storage.term_at(index) == Some(self.current_term())
                && self.quorum(|id| self.matched_index(id) >= index)
            {
                self.commit_index = index;
                self.maybe_apply_committed(out);
                self.finish_joint_if_committed(out);
                let committed_membership = self.config_at(self.commit_index);
                let still_voter = committed_membership.voters.contains(&self.id)
                    || committed_membership
                        .joint_voters
                        .as_ref()
                        .is_some_and(|v| v.contains(&self.id));
                if !still_voter {
                    // Its last act as leader, so no answer is waited for.
                    for peer in &self.peers {
                        out.push(self.append_entries_for(peer, u64::MAX));
                    }
                    self.become_follower(self.current_term(), out);
                    self.leader_id = None;
                }
                break;
            }
        }
    }

    fn finish_joint_if_committed(&mut self, out: &mut Vec<Output>) {
        let Some(voters) = self.membership.joint_voters.clone() else {
            return;
        };
        let latest_config = self
            .storage
            .log()
            .iter()
            .rev()
            .find(|e| decode_membership(&e.command).is_some())
            .map(|e| e.index)
            .unwrap_or_else(|| self.storage.snapshot().map_or(0, |s| s.last_included_index));
        if latest_config > self.commit_index {
            return;
        }
        let stable = RaftMembership {
            voters,
            joint_voters: None,
            learners: self.membership.learners.clone(),
        };
        self.append_config(stable, out);
    }

    fn append_config(&mut self, membership: RaftMembership, out: &mut Vec<Output>) {
        let index = self.storage.last_log_index() + 1;
        self.storage.append_entries(
            index,
            vec![LogEntry {
                term: self.current_term(),
                index,
                command: membership_command(&membership),
            }],
        );
        self.refresh_membership();
        out.push(Output::Proposed { index });
        self.send_append_entries_to_all(out);
        self.advance_leader_commit_index(out);
    }

    fn change_membership(
        &mut self,
        voters: Vec<NodeId>,
        learners: Vec<NodeId>,
        out: &mut Vec<Output>,
    ) {
        let target = RaftMembership {
            voters: voters.clone(),
            joint_voters: None,
            learners: learners.clone(),
        };
        let latest_config = self
            .storage
            .log()
            .iter()
            .rev()
            .find(|e| decode_membership(&e.command).is_some())
            .map_or(0, |e| e.index);
        if self.ephemeral
            || self.role != Role::Leader
            || !valid_membership(&target)
            || self.membership.joint_voters.is_some()
            || latest_config > self.commit_index
            || voters.iter().any(|id| {
                !self.membership.voters.contains(id)
                    && (!self.membership.learners.contains(id)
                        || !self.acknowledged.contains(id)
                        || self.matched_index(id) < self.commit_index)
            })
        {
            out.push(Output::MembershipRejected);
            return;
        }
        let joint = if voters == self.membership.voters {
            target
        } else {
            // A removed voter remains a voter until the joint transition completes.
            RaftMembership {
                voters: self.membership.voters.clone(),
                joint_voters: Some(voters),
                learners,
            }
        };
        if !valid_membership(&joint) {
            out.push(Output::MembershipRejected);
            return;
        }
        self.append_config(joint, out);
    }

    pub fn step(&mut self, event: Event) -> Vec<Output> {
        let mut out = Vec::new();
        match event {
            Event::Message { from, msg } => self.handle_message(from, msg, &mut out),
            Event::ElectionTimeout => {
                if self.role != Role::Leader {
                    self.become_candidate(&mut out);
                }
            }
            Event::HeartbeatTimeout => {
                if self.role == Role::Leader {
                    out.push(Output::ResetHeartbeatTimer);
                    self.heartbeat(&mut out);
                }
            }
            Event::ClientPropose { command } => {
                if !self.ephemeral
                    && self.role == Role::Leader
                    && !command.starts_with(MEMBERSHIP_PREFIX)
                {
                    let index = self.storage.last_log_index() + 1;
                    self.storage.append_entries(
                        index,
                        vec![LogEntry {
                            term: self.current_term(),
                            index,
                            command,
                        }],
                    );
                    out.push(Output::Proposed { index });
                    self.advance_leader_commit_index(&mut out);
                    self.send_append_entries_to_all(&mut out);
                } else {
                    out.push(Output::ProposeRejected {
                        leader_hint: self.leader_id.clone(),
                    });
                }
            }
            Event::CompactSnapshot { index, data } => {
                let term = self.storage.term_at(index);
                let old = self.storage.snapshot().map_or(0, |s| s.last_included_index);
                if !self.ephemeral
                    && index > old
                    && index <= self.last_applied
                    && index <= self.commit_index
                    && data.len() <= MAX_SNAPSHOT_BYTES
                    && term.is_some_and(|t| t > 0)
                    && self.storage.install_snapshot(RaftSnapshot {
                        last_included_index: index,
                        last_included_term: term.unwrap(),
                        data: Arc::new(data),
                        membership: Some(self.config_at(index)),
                    })
                {
                    out.push(Output::SnapshotCompacted { index });
                } else {
                    out.push(Output::SnapshotRejected);
                }
            }
            Event::AddPeer { peer } if self.ephemeral => {
                if !peer.0.is_empty()
                    && peer.0.len() <= 128
                    && self.membership.voters.len() < 64
                    && !self.membership.voters.contains(&peer)
                {
                    self.membership.voters.push(peer);
                    self.membership.voters.sort_by(|a, b| a.0.cmp(&b.0));
                    self.genesis = self.membership.clone();
                    self.refresh_membership();
                }
            }
            Event::RemovePeer { peer } if self.ephemeral => {
                if peer != self.id {
                    self.membership.voters.retain(|id| id != &peer);
                    self.genesis = self.membership.clone();
                    self.refresh_membership();
                    self.votes_received.remove(&peer);
                }
            }
            Event::AddPeer { peer } | Event::AddLearner { peer } => {
                let mut learners = self.membership.learners.clone();
                if !self.voter(&peer) && !learners.contains(&peer) {
                    learners.push(peer);
                }
                self.change_membership(self.membership.voters.clone(), learners, &mut out);
            }
            Event::RemovePeer { peer } => {
                let voters = self
                    .membership
                    .voters
                    .iter()
                    .filter(|id| *id != &peer)
                    .cloned()
                    .collect();
                let learners = self
                    .membership
                    .learners
                    .iter()
                    .filter(|id| *id != &peer)
                    .cloned()
                    .collect();
                self.change_membership(voters, learners, &mut out);
            }
            Event::ChangeMembership { voters, learners } => {
                self.change_membership(voters, learners, &mut out)
            }
        }
        out
    }

    fn handle_message(&mut self, from: NodeId, msg: RaftMessage, out: &mut Vec<Output>) {
        if self.ephemeral {
            let election_only = match &msg {
                RaftMessage::RequestVote {
                    last_log_index,
                    last_log_term,
                    ..
                } => *last_log_index == 0 && *last_log_term == 0,
                RaftMessage::RequestVoteResponse { .. } => true,
                RaftMessage::AppendEntries {
                    prev_log_index,
                    prev_log_term,
                    entries,
                    leader_commit,
                    ..
                } => {
                    *prev_log_index == 0
                        && *prev_log_term == 0
                        && entries.is_empty()
                        && *leader_commit == 0
                }
                RaftMessage::AppendEntriesResponse { match_index, .. } => *match_index == 0,
                _ => false,
            };
            if !election_only {
                return;
            }
        }
        let claimed = match &msg {
            RaftMessage::RequestVote { candidate_id, .. } => candidate_id,
            RaftMessage::RequestVoteResponse { voter_id, .. } => voter_id,
            RaftMessage::AppendEntries { leader_id, .. }
            | RaftMessage::InstallSnapshot { leader_id, .. } => leader_id,
            RaftMessage::AppendEntriesResponse { follower_id, .. }
            | RaftMessage::InstallSnapshotResponse { follower_id, .. }
            | RaftMessage::AppendEntriesConflict { follower_id, .. } => follower_id,
        };
        if &from != claimed || (!self.accepts_peer(&from) && from != self.id) {
            return;
        }
        let msg_term = msg.term();
        if msg_term > self.current_term() {
            self.become_follower(msg_term, out);
        }
        match msg {
            RaftMessage::RequestVote {
                term,
                candidate_id,
                last_log_index,
                last_log_term,
            } => {
                let up_to_date = last_log_term > self.storage.last_log_term()
                    || (last_log_term == self.storage.last_log_term()
                        && last_log_index >= self.storage.last_log_index());
                let can_vote = self.storage.voted_for().is_none_or(|id| id == candidate_id);
                let grant = term == self.current_term()
                    && self.voter(&self.id)
                    && self.voter(&candidate_id)
                    && can_vote
                    && up_to_date;
                if grant {
                    self.storage
                        .set_term_and_vote(term, Some(candidate_id.clone()));
                    out.push(Output::ResetElectionTimer);
                }
                out.push(Output::SendMessage {
                    to: candidate_id,
                    msg: RaftMessage::RequestVoteResponse {
                        term: self.current_term(),
                        vote_granted: grant,
                        voter_id: self.id.clone(),
                    },
                });
            }
            RaftMessage::RequestVoteResponse {
                term,
                vote_granted,
                voter_id,
            } => {
                if self.role != Role::Candidate
                    || term != self.current_term()
                    || !self.voter(&voter_id)
                {
                    return;
                }
                if vote_granted {
                    self.votes_received.insert(voter_id);
                    if self.quorum(|id| self.votes_received.contains(id)) {
                        self.become_leader(out);
                    }
                }
            }
            RaftMessage::AppendEntries {
                term,
                leader_id,
                prev_log_index,
                prev_log_term,
                entries,
                leader_commit,
            } => {
                if term < self.current_term() {
                    out.push(Output::SendMessage {
                        to: leader_id,
                        msg: RaftMessage::AppendEntriesResponse {
                            term: self.current_term(),
                            success: false,
                            match_index: 0,
                            follower_id: self.id.clone(),
                        },
                    });
                    return;
                }
                if self.role != Role::Follower {
                    self.become_follower(term, out);
                }
                self.leader_id = Some(leader_id.clone());
                out.push(Output::ResetElectionTimer);
                let sequential = entries.iter().enumerate().all(|(i, e)| {
                    e.index == prev_log_index.saturating_add(i as u64 + 1)
                        && e.term > 0
                        && e.term <= term
                        && (!e.command.starts_with(MEMBERSHIP_PREFIX)
                            || decode_membership(&e.command).is_some())
                });
                if !sequential {
                    return;
                }
                if self.storage.term_at(prev_log_index) != Some(prev_log_term) {
                    let conflict_term = self.storage.term_at(prev_log_index);
                    let conflict_index = if let Some(t) = conflict_term {
                        self.storage
                            .log()
                            .iter()
                            .find(|e| e.term == t)
                            .map_or(prev_log_index, |e| e.index)
                    } else {
                        self.storage.last_log_index().saturating_add(1)
                    };
                    // Keep the legacy rejection for peers predating conflict hints.
                    out.push(Output::SendMessage {
                        to: leader_id.clone(),
                        msg: RaftMessage::AppendEntriesResponse {
                            term,
                            success: false,
                            match_index: 0,
                            follower_id: self.id.clone(),
                        },
                    });
                    out.push(Output::SendMessage {
                        to: leader_id,
                        msg: RaftMessage::AppendEntriesConflict {
                            term,
                            follower_id: self.id.clone(),
                            conflict_index,
                            conflict_term,
                            rejected_prev_index: prev_log_index,
                        },
                    });
                    return;
                }
                let matched = prev_log_index.saturating_add(entries.len() as u64);
                if let Some(position) = entries
                    .iter()
                    .position(|e| self.storage.term_at(e.index) != Some(e.term))
                {
                    let start = entries[position].index;
                    if start <= self.commit_index {
                        return;
                    }
                    self.storage
                        .append_entries(start, entries[position..].to_vec());
                    self.refresh_membership();
                }
                // A delayed partial append/heartbeat certifies only its prefix.
                let commit = leader_commit.min(matched);
                if commit > self.commit_index {
                    self.commit_index = commit;
                    self.maybe_apply_committed(out);
                }
                out.push(Output::SendMessage {
                    to: leader_id,
                    msg: RaftMessage::AppendEntriesResponse {
                        term,
                        success: true,
                        match_index: matched,
                        follower_id: self.id.clone(),
                    },
                });
            }
            RaftMessage::AppendEntriesResponse {
                term,
                success,
                match_index,
                follower_id,
            } => {
                if self.role != Role::Leader
                    || term != self.current_term()
                    || !self.peers.contains(&follower_id)
                {
                    return;
                }
                let flow = self.flows.entry(follower_id.clone()).or_default();
                let was_silent = std::mem::take(&mut flow.silent_ticks) >= SILENT_TICKS;
                if success {
                    if match_index > self.storage.last_log_index() {
                        return;
                    }
                    self.acknowledged.insert(follower_id.clone());
                    let matched = self.match_index.entry(follower_id.clone()).or_insert(0);
                    *matched = (*matched).max(match_index);
                    let pending = match &mut flow.in_flight {
                        // The answer to a heartbeat or to an older copy.
                        Some(in_flight) if match_index < in_flight.last => {
                            if was_silent {
                                // It is back. What was sent before is lost.
                                in_flight.age = 0;
                                in_flight.resend_at = RESEND_TICKS;
                                self.resend(&follower_id, out);
                            }
                            true
                        }
                        _ => {
                            if let Some(done) = flow.in_flight.take() {
                                flow.last_age = done.age.min(MAX_RESEND_TICKS);
                            }
                            let next = self.next_index.entry(follower_id.clone()).or_insert(1);
                            *next = (*next).max(match_index + 1);
                            false
                        }
                    };
                    self.advance_leader_commit_index(out);
                    if !pending && self.role == Role::Leader {
                        self.send_pending(&follower_id, out);
                    }
                } else {
                    if flow.sends_conflicts || flow.in_flight.as_ref().is_some_and(|f| f.snapshot) {
                        return;
                    }
                    let next = self.next_index.entry(follower_id.clone()).or_insert(1);
                    *next = next.saturating_sub(1).max(1);
                    flow.rejected_prev = Some(*next);
                    self.start_exchange(&follower_id, out);
                }
            }
            RaftMessage::AppendEntriesConflict {
                term,
                follower_id,
                conflict_index,
                conflict_term,
                rejected_prev_index,
            } => {
                if self.role != Role::Leader
                    || term != self.current_term()
                    || !self.peers.contains(&follower_id)
                {
                    return;
                }
                let next = self.next_index.get(&follower_id).copied().unwrap_or(1);
                let flow = self.flows.entry(follower_id.clone()).or_default();
                flow.silent_ticks = 0;
                flow.sends_conflicts = true;
                // The hint may follow its plain rejection, which decremented
                // next once. Anything else answers an append that was replaced.
                if flow.rejected_prev.take() != Some(rejected_prev_index)
                    && next != rejected_prev_index.saturating_add(1)
                {
                    return;
                }
                let jump = conflict_term
                    .and_then(|t| {
                        self.storage
                            .log()
                            .iter()
                            .rev()
                            .find(|e| e.term == t)
                            .map(|e| (e.index + 1).min(rejected_prev_index))
                    })
                    .unwrap_or(conflict_index)
                    .min(self.storage.last_log_index() + 1)
                    .max(1);
                if jump != next {
                    self.next_index.insert(follower_id.clone(), jump);
                    self.start_exchange(&follower_id, out);
                }
            }
            RaftMessage::InstallSnapshot {
                term,
                leader_id,
                snapshot,
            } => {
                if term < self.current_term() {
                    out.push(Output::SendMessage {
                        to: leader_id,
                        msg: RaftMessage::InstallSnapshotResponse {
                            term: self.current_term(),
                            follower_id: self.id.clone(),
                            success: false,
                            last_included_index: snapshot.last_included_index,
                        },
                    });
                    return;
                }
                if self.role != Role::Follower {
                    self.become_follower(term, out);
                }
                self.leader_id = Some(leader_id.clone());
                out.push(Output::ResetElectionTimer);
                let local_snapshot = self.storage.snapshot();
                let boundary = local_snapshot.as_ref().map_or(0, |s| s.last_included_index);
                let valid = snapshot.last_included_index > 0
                    && snapshot.last_included_term > 0
                    && snapshot.last_included_term <= term
                    && snapshot.data.len() <= MAX_SNAPSHOT_BYTES
                    && snapshot.membership.as_ref().is_none_or(valid_membership);
                let already = valid
                    && (snapshot.last_included_index < boundary
                        || (snapshot.last_included_index == boundary
                            && local_snapshot.as_ref().is_some_and(|old| {
                                old.last_included_term == snapshot.last_included_term
                            })));
                let installed = valid
                    && snapshot.last_included_index > self.commit_index
                    && self.storage.install_snapshot(snapshot.clone());
                if installed {
                    self.commit_index = snapshot.last_included_index;
                    self.last_applied = snapshot.last_included_index;
                    self.refresh_membership();
                    out.push(Output::InstallSnapshot {
                        snapshot: snapshot.clone(),
                    });
                }
                out.push(Output::SendMessage {
                    to: leader_id,
                    msg: RaftMessage::InstallSnapshotResponse {
                        term: self.current_term(),
                        follower_id: self.id.clone(),
                        success: already || installed,
                        last_included_index: snapshot.last_included_index,
                    },
                });
            }
            RaftMessage::InstallSnapshotResponse {
                term,
                follower_id,
                success,
                last_included_index,
            } => {
                if self.role != Role::Leader
                    || term != self.current_term()
                    || !self.peers.contains(&follower_id)
                {
                    return;
                }
                let flow = self.flows.entry(follower_id.clone()).or_default();
                flow.silent_ticks = 0;
                if !success {
                    return;
                }
                if self
                    .storage
                    .snapshot()
                    .is_none_or(|s| s.last_included_index != last_included_index)
                {
                    return;
                }
                self.acknowledged.insert(follower_id.clone());
                let matched = self.match_index.entry(follower_id.clone()).or_insert(0);
                *matched = (*matched).max(last_included_index);
                if flow
                    .in_flight
                    .as_ref()
                    .is_none_or(|f| f.last <= last_included_index)
                {
                    if let Some(done) = flow.in_flight.take() {
                        flow.last_age = done.age.min(MAX_RESEND_TICKS);
                    }
                    let next = self.next_index.entry(follower_id.clone()).or_insert(1);
                    *next = (*next).max(last_included_index + 1);
                    self.start_exchange(&follower_id, out);
                }
            }
        }
    }
}

impl RaftState<crate::storage::MemoryStorage> {
    /// Advisory election for a transient control plane. Discovery changes
    /// voters immediately, so this mode cannot replicate application data.
    pub fn new_ephemeral(id: NodeId, peers: Vec<NodeId>) -> Self {
        let mut state = Self::new(id, peers, crate::storage::MemoryStorage::new());
        state.ephemeral = true;
        state
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::MemoryStorage;

    fn node(id: &str, peers: &[&str]) -> RaftState<MemoryStorage> {
        RaftState::new(
            NodeId(id.to_string()),
            peers.iter().map(|p| NodeId(p.to_string())).collect(),
            MemoryStorage::new(),
        )
    }

    #[test]
    fn election_majority_votes_becomes_leader() {
        let mut n = node("a", &["b", "c"]);
        let out = n.step(Event::ElectionTimeout);
        assert_eq!(n.role, Role::Candidate);
        assert_eq!(n.current_term(), 1);
        assert!(out
            .iter()
            .any(|o| matches!(o, Output::SendMessage { to, .. } if to.0 == "b")));
        assert!(out
            .iter()
            .any(|o| matches!(o, Output::SendMessage { to, .. } if to.0 == "c")));

        // Self-vote + one peer vote is already a majority of 3.
        let out = n.step(Event::Message {
            from: NodeId("b".into()),
            msg: RaftMessage::RequestVoteResponse {
                term: 1,
                vote_granted: true,
                voter_id: NodeId("b".into()),
            },
        });
        assert_eq!(n.role, Role::Leader);
        assert!(out.contains(&Output::BecameLeader));

        // A late vote from "c" arriving after leadership must not panic
        // or regress state.
        let out = n.step(Event::Message {
            from: NodeId("c".into()),
            msg: RaftMessage::RequestVoteResponse {
                term: 1,
                vote_granted: true,
                voter_id: NodeId("c".into()),
            },
        });
        assert_eq!(n.role, Role::Leader);
        assert!(!out.contains(&Output::BecameLeader));
    }

    #[test]
    fn higher_term_forces_follower() {
        let mut n = node("a", &["b", "c"]);
        n.step(Event::ElectionTimeout); // becomes candidate at term 1
        assert_eq!(n.role, Role::Candidate);

        let out = n.step(Event::Message {
            from: NodeId("b".into()),
            msg: RaftMessage::AppendEntries {
                term: 5,
                leader_id: NodeId("b".into()),
                prev_log_index: 0,
                prev_log_term: 0,
                entries: vec![],
                leader_commit: 0,
            },
        });
        assert_eq!(n.role, Role::Follower);
        assert_eq!(n.current_term(), 5);
        assert!(out.iter().any(|o| matches!(
            o,
            Output::SendMessage {
                msg: RaftMessage::AppendEntriesResponse { success: true, .. },
                ..
            }
        )));
    }

    #[test]
    fn vote_denied_on_stale_log() {
        let mut n = node("a", &["b"]);
        // Give the follower a log entry at term 1.
        n.storage.set_term_and_vote(1, None);
        n.storage.append_entries(
            1,
            vec![LogEntry {
                term: 1,
                index: 1,
                command: vec![],
            }],
        );

        let out = n.step(Event::Message {
            from: NodeId("b".into()),
            msg: RaftMessage::RequestVote {
                term: 2,
                candidate_id: NodeId("b".into()),
                last_log_index: 0,
                last_log_term: 0,
            },
        });
        let granted = out.iter().any(|o| {
            matches!(
                o,
                Output::SendMessage {
                    msg: RaftMessage::RequestVoteResponse {
                        vote_granted: true,
                        ..
                    },
                    ..
                }
            )
        });
        assert!(!granted, "candidate with stale log must not get the vote");
    }

    fn make_leader(id: &str, peers: &[&str]) -> RaftState<MemoryStorage> {
        let mut n = node(id, peers);
        n.step(Event::ElectionTimeout);
        for p in peers {
            n.step(Event::Message {
                from: NodeId(p.to_string()),
                msg: RaftMessage::RequestVoteResponse {
                    term: 1,
                    vote_granted: true,
                    voter_id: NodeId(p.to_string()),
                },
            });
        }
        assert_eq!(n.role, Role::Leader);
        n
    }

    #[test]
    fn log_replication_and_commit_advance_on_quorum() {
        let mut leader = make_leader("a", &["b", "c"]);
        let out = leader.step(Event::ClientPropose {
            command: b"x".to_vec(),
        });
        assert!(out.contains(&Output::Proposed { index: 1 }));
        assert_eq!(leader.commit_index, 0, "not yet committed, no acks");

        // "b" acknowledges -> still not a majority of the *other* votes
        // needed beyond the leader itself (2 of 3 total).
        let out = leader.step(Event::Message {
            from: NodeId("b".into()),
            msg: RaftMessage::AppendEntriesResponse {
                term: 1,
                success: true,
                match_index: 1,
                follower_id: NodeId("b".into()),
            },
        });
        assert_eq!(leader.commit_index, 1, "leader + b = quorum of 2/3");
        assert!(out
            .iter()
            .any(|o| matches!(o, Output::ApplyCommitted { entries } if entries.len() == 1)));

        // "c" acking later shouldn't re-apply already-applied entries.
        let out = leader.step(Event::Message {
            from: NodeId("c".into()),
            msg: RaftMessage::AppendEntriesResponse {
                term: 1,
                success: true,
                match_index: 1,
                follower_id: NodeId("c".into()),
            },
        });
        assert!(!out
            .iter()
            .any(|o| matches!(o, Output::ApplyCommitted { .. })));
    }

    #[test]
    fn returning_follower_applies_missed_commands_in_order() {
        let mut peers = [
            node("a", &["b", "c"]),
            node("b", &["a", "c"]),
            node("c", &["a", "b"]),
        ];
        let ids = [NodeId("a".into()), NodeId("b".into()), NodeId("c".into())];
        let mut applied = [Vec::new(), Vec::new(), Vec::new()];
        let mut deliver = |event, pause_follower| {
            let mut pending = std::collections::VecDeque::from([(0, event)]);
            while let Some((recipient, event)) = pending.pop_front() {
                for output in peers[recipient].step(event) {
                    match output {
                        Output::SendMessage { to, msg } => {
                            let target = ids.iter().position(|id| *id == to).unwrap();
                            if pause_follower && target == 2 {
                                continue;
                            }
                            pending.push_back((
                                target,
                                Event::Message {
                                    from: ids[recipient].clone(),
                                    msg,
                                },
                            ));
                        }
                        Output::ApplyCommitted { entries } => applied[recipient].extend(entries),
                        _ => {}
                    }
                }
            }
            applied.clone()
        };

        deliver(Event::ElectionTimeout, false);
        for command in [b"first", b"later"] {
            deliver(
                Event::ClientPropose {
                    command: command.to_vec(),
                },
                true,
            );
        }

        let expected = [(1, b"first".as_slice()), (2, b"later".as_slice())];
        let before = deliver(Event::HeartbeatTimeout, true);
        for entries in &before[..2] {
            assert!(entries
                .iter()
                .map(|entry| (entry.index, entry.command.as_slice()))
                .eq(expected));
        }
        assert!(before[2].is_empty());

        let after = deliver(Event::HeartbeatTimeout, false);
        for entries in &after {
            assert_eq!(entries, &before[0]);
        }
        assert_eq!(deliver(Event::HeartbeatTimeout, false), after);
        for peer in &peers {
            assert_eq!(peer.commit_index, 2);
            assert_eq!(peer.last_applied, 2);
        }
    }

    #[test]
    fn conflicting_entries_are_truncated() {
        let mut follower = node("a", &["leader"]);
        // Follower has a stale, uncommitted entry at index 1 term 1.
        follower.storage.set_term_and_vote(1, None);
        follower.storage.append_entries(
            1,
            vec![LogEntry {
                term: 1,
                index: 1,
                command: b"old".to_vec(),
            }],
        );

        // Leader (term 2) sends a conflicting entry at index 1.
        let out = follower.step(Event::Message {
            from: NodeId("leader".into()),
            msg: RaftMessage::AppendEntries {
                term: 2,
                leader_id: NodeId("leader".into()),
                prev_log_index: 0,
                prev_log_term: 0,
                entries: vec![LogEntry {
                    term: 2,
                    index: 1,
                    command: b"new".to_vec(),
                }],
                leader_commit: 1,
            },
        });
        assert!(out.iter().any(|o| matches!(
            o,
            Output::SendMessage {
                msg: RaftMessage::AppendEntriesResponse { success: true, .. },
                ..
            }
        )));
        assert_eq!(follower.storage.log().len(), 1);
        assert_eq!(follower.storage.log()[0].command, b"new".to_vec());
        assert_eq!(follower.storage.log()[0].term, 2);
    }

    /// A candidate that fails to reach quorum before its election timer
    /// fires again must start a fresh election at a strictly higher term,
    /// discarding the votes it had already collected.
    #[test]
    fn split_vote_starts_new_election_at_higher_term() {
        // 4-node cluster: quorum is 3 (self + 2), so a lone peer vote
        // isn't enough and a second timeout must occur.
        let mut n = node("a", &["b", "c", "d"]);
        n.step(Event::ElectionTimeout);
        assert_eq!(n.role, Role::Candidate);
        assert_eq!(n.current_term(), 1);

        let out = n.step(Event::Message {
            from: NodeId("b".into()),
            msg: RaftMessage::RequestVoteResponse {
                term: 1,
                vote_granted: true,
                voter_id: NodeId("b".into()),
            },
        });
        assert_eq!(n.role, Role::Candidate, "2 of 4 votes is not a quorum of 3");
        assert!(!out.contains(&Output::BecameLeader));

        // Election timer fires again: split vote, start a new election.
        let out = n.step(Event::ElectionTimeout);
        assert_eq!(n.role, Role::Candidate);
        assert_eq!(n.current_term(), 2, "must bump to a strictly higher term");
        assert!(out.contains(&Output::ResetElectionTimer));

        // The stale vote from the previous term must not count now.
        let out = n.step(Event::Message {
            from: NodeId("b".into()),
            msg: RaftMessage::RequestVoteResponse {
                term: 1,
                vote_granted: true,
                voter_id: NodeId("b".into()),
            },
        });
        assert_eq!(n.role, Role::Candidate);
        assert!(!out.contains(&Output::BecameLeader));

        // Two fresh votes at the new term reach quorum (self + b + c).
        n.step(Event::Message {
            from: NodeId("b".into()),
            msg: RaftMessage::RequestVoteResponse {
                term: 2,
                vote_granted: true,
                voter_id: NodeId("b".into()),
            },
        });
        let out = n.step(Event::Message {
            from: NodeId("c".into()),
            msg: RaftMessage::RequestVoteResponse {
                term: 2,
                vote_granted: true,
                voter_id: NodeId("c".into()),
            },
        });
        assert_eq!(n.role, Role::Leader);
        assert!(out.contains(&Output::BecameLeader));
    }

    /// A candidate must step down the moment it hears from a leader whose
    /// term is at least as current as its own — even when the term is
    /// exactly equal (not just strictly higher).
    #[test]
    fn candidate_steps_down_on_append_entries_same_term() {
        let mut n = node("a", &["b", "c"]);
        n.step(Event::ElectionTimeout); // candidate at term 1
        assert_eq!(n.role, Role::Candidate);
        assert_eq!(n.current_term(), 1);

        let out = n.step(Event::Message {
            from: NodeId("b".into()),
            msg: RaftMessage::AppendEntries {
                term: 1, // same term, not higher
                leader_id: NodeId("b".into()),
                prev_log_index: 0,
                prev_log_term: 0,
                entries: vec![],
                leader_commit: 0,
            },
        });
        assert_eq!(n.role, Role::Follower);
        assert_eq!(n.current_term(), 1);
        assert_eq!(n.leader_id, Some(NodeId("b".into())));
        // Note: `BecameFollower` is only emitted when stepping down from
        // Leader (it signals leadership loss); a Candidate->Follower
        // transition doesn't emit it, but the accept response below
        // confirms the step-down actually took effect.
        assert!(out.iter().any(|o| matches!(
            o,
            Output::SendMessage {
                msg: RaftMessage::AppendEntriesResponse { success: true, .. },
                ..
            }
        )));
    }

    /// A leader that learns of a higher term (via any message, not just
    /// AppendEntries) must step down and drop its leader-only state.
    #[test]
    fn leader_steps_down_on_higher_term_response() {
        let mut leader = make_leader("a", &["b", "c"]);
        assert_eq!(leader.role, Role::Leader);

        let out = leader.step(Event::Message {
            from: NodeId("b".into()),
            msg: RaftMessage::AppendEntriesResponse {
                term: 9,
                success: false,
                match_index: 0,
                follower_id: NodeId("b".into()),
            },
        });
        assert_eq!(leader.role, Role::Follower);
        assert_eq!(leader.current_term(), 9);
        assert!(out.contains(&Output::BecameFollower));

        // Leader-only bookkeeping must be cleared so a subsequent
        // election doesn't inherit stale next_index/match_index state.
        assert!(leader.next_index.is_empty());
        assert!(leader.match_index.is_empty());

        // No longer the leader, so a client proposal must be rejected.
        let out = leader.step(Event::ClientPropose {
            command: b"x".to_vec(),
        });
        assert!(out
            .iter()
            .any(|o| matches!(o, Output::ProposeRejected { .. })));
    }

    fn accepted(match_index: u64) -> Event {
        Event::Message {
            from: NodeId("b".into()),
            msg: RaftMessage::AppendEntriesResponse {
                term: 1,
                success: true,
                match_index,
                follower_id: NodeId("b".into()),
            },
        }
    }

    /// First index and number of entries of every append.
    fn appends(out: &[Output]) -> Vec<(u64, usize)> {
        out.iter()
            .filter_map(|o| match o {
                Output::SendMessage {
                    msg:
                        RaftMessage::AppendEntries {
                            prev_log_index,
                            entries,
                            ..
                        },
                    ..
                } => Some((prev_log_index + 1, entries.len())),
                _ => None,
            })
            .collect()
    }

    fn propose(leader: &mut RaftState<MemoryStorage>) -> Vec<(u64, usize)> {
        appends(&leader.step(Event::ClientPropose {
            command: b"x".to_vec(),
        }))
    }

    #[test]
    fn a_follower_gets_one_append_at_a_time() {
        let mut leader = make_leader("a", &["b"]);
        leader.step(accepted(0));
        assert_eq!(propose(&mut leader), [(1, 1)]);
        for _ in 0..5 {
            assert_eq!(propose(&mut leader), []);
        }
        // Heartbeats go on without entries, their answers start nothing.
        assert_eq!(appends(&leader.step(Event::HeartbeatTimeout)), [(1, 0)]);
        assert_eq!(appends(&leader.step(accepted(0))), []);
        // The answer releases everything that has gathered, once.
        assert_eq!(appends(&leader.step(accepted(1))), [(2, 5)]);
        assert_eq!(appends(&leader.step(accepted(1))), []);
        assert_eq!(appends(&leader.step(accepted(6))), []);
        assert_eq!(propose(&mut leader), [(7, 1)]);
    }

    #[test]
    fn a_lost_append_is_repeated_with_growing_pauses() {
        let mut leader = make_leader("a", &["b"]);
        leader.step(accepted(0));
        propose(&mut leader);
        propose(&mut leader);
        let repeated: Vec<_> = (1..=60)
            .filter(|_| {
                let sent = appends(&leader.step(Event::HeartbeatTimeout));
                assert_eq!(sent.len(), 1, "the heartbeat must not stop");
                // Always the same range, or both answers would continue.
                assert!(sent[0] == (1, 0) || sent[0] == (1, 1), "{sent:?}");
                sent[0].1 > 0
            })
            .collect();
        assert_eq!(repeated, [3, 6, 12, 24, 40, 56]);
        // Once the follower is heard again there is no reason to wait.
        assert_eq!(appends(&leader.step(accepted(0))), [(1, 1)]);
        assert_eq!(appends(&leader.step(accepted(0))), []);
        assert_eq!(appends(&leader.step(accepted(1))), [(2, 1)]);
        assert_eq!(appends(&leader.step(accepted(1))), [], "the second copy");
    }

    #[test]
    fn a_snapshot_is_not_repeated_with_every_heartbeat() {
        let mut leader = make_leader("a", &["b", "c"]);
        for _ in 0..4 {
            propose(&mut leader);
        }
        leader.step(accepted(4));
        let out = leader.step(Event::CompactSnapshot {
            index: 4,
            data: vec![7],
        });
        assert_eq!(out, [Output::SnapshotCompacted { index: 4 }]);
        let c = || NodeId("c".into());
        let is_snapshot = |o: &Output| {
            matches!(o, Output::SendMessage { to, msg: RaftMessage::InstallSnapshot { .. } }
                if *to == c())
        };
        let out = leader.step(Event::Message {
            from: c(),
            msg: RaftMessage::AppendEntriesConflict {
                term: 1,
                follower_id: c(),
                conflict_index: 1,
                conflict_term: None,
                rejected_prev_index: 0,
            },
        });
        // The probe of the new leader asked for index 0, so nothing changes.
        assert!(!out.iter().any(is_snapshot));
        let sent: Vec<_> = (1..=10)
            .filter(|_| leader.step(Event::HeartbeatTimeout).iter().any(is_snapshot))
            .collect();
        assert_eq!(sent, [1, 4, 7]);
        let out = leader.step(Event::Message {
            from: c(),
            msg: RaftMessage::InstallSnapshotResponse {
                term: 1,
                follower_id: c(),
                success: true,
                last_included_index: 4,
            },
        });
        assert_eq!(appends(&out), [(5, 0)]);
    }

    #[test]
    fn a_late_short_append_does_not_lower_the_commit_index() {
        let mut follower = node("b", &["a"]);
        let append = |prev, entries: Vec<LogEntry>| Event::Message {
            from: NodeId("a".into()),
            msg: RaftMessage::AppendEntries {
                term: 1,
                leader_id: NodeId("a".into()),
                prev_log_index: prev,
                prev_log_term: prev.min(1),
                entries,
                leader_commit: 3,
            },
        };
        let entries = (1..=2)
            .map(|index| LogEntry {
                term: 1,
                index,
                command: vec![],
            })
            .collect();
        follower.step(append(0, entries));
        assert_eq!(follower.commit_index, 2);
        follower.step(append(0, vec![]));
        assert_eq!(follower.commit_index, 2);
    }

    /// Delivers everything between a leader and one follower. Returns the
    /// number of messages, or fails if they never stop.
    fn exchange(
        leader: &mut RaftState<MemoryStorage>,
        follower: &mut RaftState<MemoryStorage>,
        event: Event,
        hints: bool,
    ) -> usize {
        let mut queue = std::collections::VecDeque::from([(true, event)]);
        let mut messages = 0;
        while let Some((to_leader, event)) = queue.pop_front() {
            let (node, from) = if to_leader {
                (&mut *leader, "a")
            } else {
                (&mut *follower, "b")
            };
            for output in node.step(event) {
                let Output::SendMessage { msg, .. } = output else {
                    continue;
                };
                if !hints && matches!(msg, RaftMessage::AppendEntriesConflict { .. }) {
                    continue;
                }
                messages += 1;
                assert!(messages < 200, "the exchange does not end");
                let from = NodeId(from.into());
                queue.push_back((!to_leader, Event::Message { from, msg }));
            }
        }
        messages
    }

    /// Followers without conflict hints are stepped back one by one. One that
    /// came back without its log gets it again, in more than one append.
    #[test]
    fn followers_behind_the_probe_catch_up_without_extra_exchanges() {
        for (hints, limit, entries) in [(true, 12, 300), (false, 70, 30)] {
            let mut leader = make_leader("a", &["b"]);
            let mut follower = node("b", &["a"]);
            for _ in 0..entries {
                exchange(
                    &mut leader,
                    &mut follower,
                    Event::ClientPropose { command: vec![1] },
                    hints,
                );
            }
            let mut restarted = node("b", &["a"]);
            for _ in 0..3 {
                let sent = exchange(&mut leader, &mut restarted, Event::HeartbeatTimeout, hints);
                assert!(sent <= limit, "{sent} messages, hints {hints}");
            }
            assert_eq!(restarted.storage.log(), leader.storage.log());
        }
    }

    /// Lost, repeated and overtaking messages, restarts and compaction. The
    /// committed logs stay equal and the cluster catches up afterwards.
    #[test]
    fn an_unreliable_network_neither_splits_nor_stalls_the_log() {
        use rand::{rngs::StdRng, Rng, SeedableRng};
        for seed in 0..60 {
            let mut rng = StdRng::seed_from_u64(seed);
            let names = ["a", "b", "c"];
            let mut nodes: Vec<_> = (0..3)
                .map(|i| {
                    let peers: Vec<_> = names.iter().filter(|n| **n != names[i]).collect();
                    node(names[i], &peers.into_iter().copied().collect::<Vec<_>>())
                })
                .collect();
            let mut agreed = std::collections::BTreeMap::new();
            let mut net: Vec<(u64, usize, Event)> = Vec::new();
            let mut election = [5u64, 9, 13];
            for now in 0..6_000u64 {
                let calm = now > 4_000;
                let mut events = Vec::new();
                net.retain(|(at, to, event)| {
                    let due = *at <= now;
                    if due {
                        events.push((*to, event.clone()));
                    }
                    !due
                });
                for (i, n) in nodes.iter_mut().enumerate() {
                    if now % 10 == 0 {
                        events.push((i, Event::HeartbeatTimeout));
                    }
                    if now >= election[i] {
                        election[i] = now + rng.gen_range(60..120);
                        events.push((i, Event::ElectionTimeout));
                    }
                    if n.role == Role::Leader && now % 3 == 0 && now < 5_500 {
                        let command = now.to_be_bytes().to_vec();
                        events.push((i, Event::ClientPropose { command }));
                    }
                    if rng.gen_ratio(1, 150) {
                        let index = n.last_applied;
                        events.push((
                            i,
                            Event::CompactSnapshot {
                                index,
                                data: vec![],
                            },
                        ));
                    }
                    if !calm && rng.gen_ratio(1, 800) {
                        // The process restarts with what it had stored.
                        let storage = std::mem::take(&mut n.storage);
                        *n = RaftState::with_membership(n.id.clone(), n.genesis.clone(), storage)
                            .unwrap();
                    }
                }
                for (i, event) in events {
                    for output in nodes[i].step(event) {
                        match output {
                            Output::ResetElectionTimer => {
                                election[i] = now + rng.gen_range(60..120);
                            }
                            Output::ApplyCommitted { entries } => {
                                for e in entries {
                                    assert!(decode_membership(&e.command).is_none());
                                    let known = agreed.entry(e.index).or_insert_with(|| e.clone());
                                    assert_eq!(*known, e, "seed {seed}");
                                }
                            }
                            Output::SendMessage { to, msg } => {
                                let to = names.iter().position(|n| *n == to.0).unwrap();
                                let copies = match rng.gen_range(0..10) {
                                    0 | 1 if !calm => 0,
                                    2 if !calm => 2,
                                    _ => 1,
                                };
                                for _ in 0..copies {
                                    let from = nodes[i].id.clone();
                                    let msg = msg.clone();
                                    let at = now + rng.gen_range(3..18);
                                    net.push((at, to, Event::Message { from, msg }));
                                }
                            }
                            _ => {}
                        }
                    }
                }
                assert!(net.len() < 60, "seed {seed}: {} messages", net.len());
            }
            let last = nodes[0].storage.last_log_index();
            assert!(last > 500, "seed {seed}: {last}");
            for n in &nodes {
                assert_eq!(n.last_applied, last, "seed {seed}");
            }
        }
    }

    /// The old leader replicated two commands but stopped before anyone
    /// learned that they were committed. Nothing is proposed afterwards.
    #[test]
    fn a_new_leader_commits_inherited_commands_without_a_proposal() {
        let inherited: Vec<_> = (1..=2)
            .map(|index| LogEntry {
                term: 1,
                index,
                command: vec![index as u8],
            })
            .collect();
        let mut nodes = [node("b", &["a", "c"]), node("c", &["a", "b"])];
        for n in &mut nodes {
            n.storage.set_term_and_vote(1, Some(NodeId("a".into())));
            n.storage.append_entries(1, inherited.clone());
        }
        let mut applied = [Vec::new(), Vec::new()];
        let mut run = |nodes: &mut [RaftState<MemoryStorage>; 2], event| {
            let mut queue = std::collections::VecDeque::from([(0, event)]);
            while let Some((at, event)) = queue.pop_front() {
                for output in nodes[at].step(event) {
                    match output {
                        Output::SendMessage { to, msg } if to != NodeId("a".into()) => {
                            let from = nodes[at].id.clone();
                            queue.push_back((1 - at, Event::Message { from, msg }));
                        }
                        Output::ApplyCommitted { entries } => applied[at].extend(entries),
                        _ => {}
                    }
                }
            }
            applied.clone()
        };

        let after_election = run(&mut nodes, Event::ElectionTimeout);
        assert_eq!(nodes[0].role, Role::Leader);
        assert_eq!(after_election[0], inherited);
        // The follower learns the commit index with the next heartbeat.
        let after_heartbeat = run(&mut nodes, Event::HeartbeatTimeout);
        assert_eq!(after_heartbeat, [inherited.clone(), inherited]);

        for n in &nodes {
            assert_eq!(n.commit_index, 3);
            // Older versions keep entries in this form from the application.
            let added = &n.storage.log()[2];
            assert_eq!(added.term, 2);
            assert_eq!(
                decode_membership(&added.command).as_ref(),
                Some(&n.membership)
            );
            assert_eq!(n.membership, n.genesis);
        }
        let out = nodes[0].step(Event::ClientPropose { command: vec![3] });
        assert!(out.contains(&Output::Proposed { index: 4 }));
    }

    /// All nodes have one inherited command, and the first was just elected.
    /// Returns also the answers to what it sent.
    fn large_cluster_leader(voters: usize, nodes: usize) -> (RaftState<MemoryStorage>, Vec<Event>) {
        let genesis = RaftMembership {
            voters: (0..voters).map(large_id).collect(),
            joint_voters: None,
            learners: (voters..nodes).map(large_id).collect(),
        };
        let mut storage = MemoryStorage::new();
        storage.set_term_and_vote(1, None);
        let inherited = LogEntry {
            term: 1,
            index: 1,
            command: vec![1],
        };
        storage.append_entries(1, vec![inherited]);
        let mut n = RaftState::with_membership(large_id(0), genesis, storage).unwrap();
        let mut out = n.step(Event::ElectionTimeout);
        for i in 1..=voters / 2 {
            out = n.step(Event::Message {
                from: large_id(i),
                msg: RaftMessage::RequestVoteResponse {
                    term: 2,
                    vote_granted: true,
                    voter_id: large_id(i),
                },
            });
        }
        assert_eq!(n.role, Role::Leader);
        assert_eq!(appends(&out).len(), nodes - 1, "all hear of the leader");
        let (answers, _) = answers(out);
        (n, answers)
    }

    fn large_id(i: usize) -> NodeId {
        NodeId(format!("{i:036}"))
    }

    /// Acknowledges every append, and lists who was sent the entry at index 2.
    fn answers(out: Vec<Output>) -> (Vec<Event>, Vec<NodeId>) {
        let (mut answers, mut second) = (Vec::new(), Vec::new());
        for output in out {
            let Output::SendMessage { to, msg } = output else {
                continue;
            };
            let RaftMessage::AppendEntries {
                prev_log_index,
                entries,
                ..
            } = msg
            else {
                continue;
            };
            if entries.iter().any(|e| e.index == 2) {
                second.push(to.clone());
            }
            answers.push(Event::Message {
                from: to.clone(),
                msg: RaftMessage::AppendEntriesResponse {
                    term: 2,
                    success: true,
                    match_index: prev_log_index + entries.len() as u64,
                    follower_id: to,
                },
            });
        }
        (answers, second)
    }

    /// Runs the leader for one heartbeat. Returns who was sent index 2.
    fn large_cluster_tick(
        n: &mut RaftState<MemoryStorage>,
        pending: &mut Vec<Event>,
    ) -> Vec<NodeId> {
        let mut sent = Vec::new();
        while let Some(event) = pending.pop() {
            let (more, second) = answers(n.step(event));
            pending.extend(more);
            sent.extend(second);
        }
        let out = n.step(Event::HeartbeatTimeout);
        assert_eq!(appends(&out).len(), n.peers.len(), "heartbeats reach all");
        let (more, second) = answers(out);
        pending.extend(more);
        sent.extend(second);
        sent
    }

    /// The added entry goes out step by step, voters first, and a command
    /// proposed meanwhile reaches everyone too.
    #[test]
    fn a_large_cluster_spreads_the_added_entry_over_heartbeats() {
        let mut shapes = vec![(64, 128)];
        if cfg!(feature = "raft-eval-learners") {
            shapes.extend([(16, 100), (16, 1_000)]);
        }
        for (voters, nodes) in shapes {
            let (mut n, mut pending) = large_cluster_leader(voters, nodes);
            for _ in 1..TERM_START_TICKS {
                assert!(large_cluster_tick(&mut n, &mut pending).is_empty());
            }
            let mut sent = large_cluster_tick(&mut n, &mut pending);
            let entry = n.storage.log()[1].command.len();
            assert!(!sent.is_empty());
            n.step(Event::ClientPropose { command: vec![2] });
            let mut ticks = 0;
            while sent.len() < nodes - 1 {
                let step = large_cluster_tick(&mut n, &mut pending);
                assert!(step.len() * entry <= n.term_start_budget().max(entry));
                sent.extend(step);
                ticks += 1;
                assert!(ticks < 1_000, "{} of {nodes}", sent.len());
            }
            for _ in 0..2 {
                sent.extend(large_cluster_tick(&mut n, &mut pending));
            }
            assert_eq!(sent.len(), nodes - 1, "everyone gets it once");
            let voter = |id: &NodeId| (0..voters).any(|i| *id == large_id(i));
            assert!(sent[..voters - 1].iter().all(voter));
            assert_eq!(n.commit_index, 3);
            assert!((1..nodes).all(|i| n.matched_index(&large_id(i)) == 3));
        }
    }

    /// The only voter commits what it inherited even if no learner answers,
    /// whether the entry is added at once or later.
    #[test]
    fn a_single_voter_commits_inherited_commands_without_any_answer() {
        let mut shapes = vec![2, 65];
        if cfg!(feature = "raft-eval-learners") {
            shapes.push(100);
        }
        for nodes in shapes {
            let (mut n, _) = large_cluster_leader(1, nodes);
            let mut applied = Vec::new();
            for _ in 0..TERM_START_TICKS {
                applied.extend(n.step(Event::HeartbeatTimeout));
            }
            assert_eq!(n.commit_index, 2, "{nodes} nodes");
            if nodes > 2 {
                let commands: Vec<_> = applied
                    .into_iter()
                    .filter_map(|o| match o {
                        Output::ApplyCommitted { entries } => Some(entries),
                        _ => None,
                    })
                    .flatten()
                    .map(|e| e.command)
                    .collect();
                assert_eq!(commands, [vec![1]]);
            }
        }
    }

    #[test]
    fn a_large_cluster_adds_no_entry_when_a_command_comes_first() {
        let (mut n, mut pending) = large_cluster_leader(64, 128);
        n.step(Event::ClientPropose { command: vec![2] });
        for _ in 0..2 * TERM_START_TICKS {
            large_cluster_tick(&mut n, &mut pending);
        }
        assert_eq!(n.storage.last_log_index(), 2);
        assert_eq!(n.commit_index, 2);
    }

    #[test]
    fn a_new_leader_adds_nothing_when_everything_is_committed() {
        let leader = make_leader("a", &["b", "c"]);
        assert!(leader.storage.log().is_empty());

        let mut n = node("a", &[]);
        n.step(Event::ElectionTimeout);
        n.step(Event::ClientPropose { command: vec![1] });
        n.become_follower(5, &mut Vec::new());
        n.step(Event::ElectionTimeout);
        assert_eq!(n.role, Role::Leader);
        assert_eq!(n.storage.last_log_index(), 1);
    }

    /// A follower must reject an AppendEntries whose prev_log_index/term
    /// don't match its own log; the leader then backs off next_index and
    /// retries with an earlier prev_log_index until it succeeds.
    #[test]
    fn mismatched_prev_log_triggers_next_index_backoff_and_retry() {
        let mut leader = make_leader("a", &["b"]);
        for cmd in [b"1".to_vec(), b"2".to_vec(), b"3".to_vec()] {
            leader.step(Event::ClientPropose { command: cmd });
        }
        assert_eq!(leader.storage.last_log_index(), 3);

        // Simulate that "b" had previously acked up through index 2 (so
        // the leader believes next_index[b] == 3), advancing commit_index
        // to 2 via the 2-node quorum.
        let out = leader.step(Event::Message {
            from: NodeId("b".into()),
            msg: RaftMessage::AppendEntriesResponse {
                term: 1,
                success: true,
                match_index: 2,
                follower_id: NodeId("b".into()),
            },
        });
        assert_eq!(leader.commit_index, 2);
        assert!(out
            .iter()
            .any(|o| matches!(o, Output::ApplyCommitted { .. })));

        // But "b"'s actual log only has entry 1 (it lost entry 2 somehow),
        // so a prev_log_index=2 probe from the leader must be rejected.
        let mut follower = node("b", &["a"]);
        follower.storage.set_term_and_vote(1, None);
        follower.storage.append_entries(
            1,
            vec![LogEntry {
                term: 1,
                index: 1,
                command: b"1".to_vec(),
            }],
        );

        let reject_out = follower.step(Event::Message {
            from: NodeId("a".into()),
            msg: RaftMessage::AppendEntries {
                term: 1,
                leader_id: NodeId("a".into()),
                prev_log_index: 2,
                prev_log_term: 1,
                entries: vec![LogEntry {
                    term: 1,
                    index: 3,
                    command: b"3".to_vec(),
                }],
                leader_commit: 2,
            },
        });
        assert!(reject_out.iter().any(|o| matches!(
            o,
            Output::SendMessage {
                msg: RaftMessage::AppendEntriesResponse { success: false, .. },
                ..
            }
        )));

        // Leader receives the rejection: decrements next_index[b] from 3
        // to 2 and immediately retries with prev_log_index=1.
        let retry_out = leader.step(Event::Message {
            from: NodeId("b".into()),
            msg: RaftMessage::AppendEntriesResponse {
                term: 1,
                success: false,
                match_index: 0,
                follower_id: NodeId("b".into()),
            },
        });
        let retry_msg = retry_out
            .into_iter()
            .find_map(|o| match o {
                Output::SendMessage {
                    msg: msg @ RaftMessage::AppendEntries { .. },
                    ..
                } => Some(msg),
                _ => None,
            })
            .expect("leader must retry with an AppendEntries after a rejection");
        let RaftMessage::AppendEntries {
            prev_log_index,
            prev_log_term,
            ref entries,
            ..
        } = retry_msg
        else {
            unreachable!()
        };
        assert_eq!(
            prev_log_index, 1,
            "must back off to the last index b actually has"
        );
        assert_eq!(prev_log_term, 1);
        assert_eq!(entries.len(), 2, "must resend entries 2 and 3");

        // Feeding the retried AppendEntries to the follower now succeeds.
        let success_out = follower.step(Event::Message {
            from: NodeId("a".into()),
            msg: retry_msg,
        });
        assert!(success_out.iter().any(|o| matches!(
            o,
            Output::SendMessage {
                msg: RaftMessage::AppendEntriesResponse {
                    success: true,
                    match_index: 3,
                    ..
                },
                ..
            }
        )));
        assert_eq!(follower.storage.log().len(), 3);
        assert_eq!(
            follower.storage.last_log_index(),
            leader.storage.last_log_index()
        );
    }

    /// commit_index must be monotonically non-decreasing, and every
    /// entry must be handed to `ApplyCommitted` exactly once, in index
    /// order, across a sequence of steps.
    #[test]
    fn commit_index_monotonic_and_entries_applied_exactly_once_in_order() {
        let mut leader = make_leader("a", &["b", "c"]);
        let mut seen_commit_indices = vec![leader.commit_index];
        let mut applied_indices = Vec::new();

        for cmd in [b"1".to_vec(), b"2".to_vec(), b"3".to_vec(), b"4".to_vec()] {
            leader.step(Event::ClientPropose { command: cmd });
        }

        // Acks trickle in out of a strict order and with duplicates;
        // commit_index must never regress and applies must stay in order
        // with no repeats.
        let acks = [
            ("b", 1u64),
            ("c", 1),
            ("b", 3),
            ("c", 2), // stale relative to c's own later ack below is fine; matches must monotonically increase per-follower in real usage, but the state machine must tolerate this defensively
            ("c", 4),
            ("b", 4),
        ];
        for (voter, match_index) in acks {
            let out = leader.step(Event::Message {
                from: NodeId(voter.into()),
                msg: RaftMessage::AppendEntriesResponse {
                    term: 1,
                    success: true,
                    match_index,
                    follower_id: NodeId(voter.into()),
                },
            });
            assert!(
                leader.commit_index >= *seen_commit_indices.last().unwrap(),
                "commit_index must never go backwards"
            );
            seen_commit_indices.push(leader.commit_index);
            for o in out {
                if let Output::ApplyCommitted { entries } = o {
                    for e in entries {
                        applied_indices.push(e.index);
                    }
                }
            }
        }

        assert_eq!(
            applied_indices,
            vec![1, 2, 3, 4],
            "must apply exactly once, in order"
        );
        assert_eq!(leader.commit_index, 4);
        assert_eq!(leader.last_applied, 4);
    }

    /// A node must vote at most once per term: a duplicate RequestVote
    /// from the same candidate re-grants (idempotent), but a competing
    /// candidate in the same term must be denied.
    #[test]
    fn votes_only_once_per_term() {
        let mut n = node("a", &["b", "c"]);

        let out = n.step(Event::Message {
            from: NodeId("b".into()),
            msg: RaftMessage::RequestVote {
                term: 1,
                candidate_id: NodeId("b".into()),
                last_log_index: 0,
                last_log_term: 0,
            },
        });
        assert!(out.iter().any(|o| matches!(
            o,
            Output::SendMessage {
                msg: RaftMessage::RequestVoteResponse {
                    vote_granted: true,
                    ..
                },
                ..
            }
        )));
        assert_eq!(n.storage.voted_for(), Some(NodeId("b".into())));

        // A different candidate in the same term must be denied.
        let out = n.step(Event::Message {
            from: NodeId("c".into()),
            msg: RaftMessage::RequestVote {
                term: 1,
                candidate_id: NodeId("c".into()),
                last_log_index: 0,
                last_log_term: 0,
            },
        });
        assert!(out.iter().any(|o| matches!(
            o,
            Output::SendMessage {
                msg: RaftMessage::RequestVoteResponse {
                    vote_granted: false,
                    ..
                },
                ..
            }
        )));
        assert_eq!(
            n.storage.voted_for(),
            Some(NodeId("b".into())),
            "vote must not change"
        );

        // A duplicate/retransmitted request from the same candidate we
        // already voted for is granted again (idempotent).
        let out = n.step(Event::Message {
            from: NodeId("b".into()),
            msg: RaftMessage::RequestVote {
                term: 1,
                candidate_id: NodeId("b".into()),
                last_log_index: 0,
                last_log_term: 0,
            },
        });
        assert!(out.iter().any(|o| matches!(
            o,
            Output::SendMessage {
                msg: RaftMessage::RequestVoteResponse {
                    vote_granted: true,
                    ..
                },
                ..
            }
        )));
        assert_eq!(n.storage.voted_for(), Some(NodeId("b".into())));
    }

    /// A single-node cluster (no peers) is already its own quorum: a
    /// client proposal must commit and apply in the very same step that
    /// produces it, with no network round-trip needed.
    #[test]
    fn single_node_cluster_commits_immediately_via_self_quorum() {
        let mut n = node("solo", &[]);
        let out = n.step(Event::ElectionTimeout);
        assert_eq!(
            n.role,
            Role::Leader,
            "sole node must self-elect immediately"
        );
        assert!(out.contains(&Output::BecameLeader));

        let out = n.step(Event::ClientPropose {
            command: b"hello".to_vec(),
        });
        assert!(out.contains(&Output::Proposed { index: 1 }));
        assert_eq!(
            n.commit_index, 1,
            "self-quorum must commit without any peer ack"
        );
        assert!(out.iter().any(
            |o| matches!(o, Output::ApplyCommitted { entries } if entries == &vec![LogEntry { term: 1, index: 1, command: b"hello".to_vec() }])
        ));
        assert_eq!(n.last_applied, 1);
    }

    #[test]
    fn recreating_raft_with_fresh_memory_storage_loses_committed_command() {
        let apply_renames = |list_name: &mut String, outputs: Vec<Output>| {
            for output in outputs {
                if let Output::ApplyCommitted { entries } = output {
                    for entry in entries {
                        *list_name = String::from_utf8(entry.command).unwrap();
                    }
                }
            }
        };
        let id = NodeId("solo".into());
        let mut original = RaftState::new(id.clone(), vec![], MemoryStorage::new());
        original.step(Event::ElectionTimeout);
        let mut original_list = String::from("Today");
        let outputs = original.step(Event::ClientPropose {
            command: b"This week".to_vec(),
        });
        apply_renames(&mut original_list, outputs);
        assert_eq!(original_list, "This week");
        assert_eq!(original.commit_index, 1);
        drop(original);

        let mut reopened = RaftState::new(id, vec![], MemoryStorage::new());
        assert!(reopened.storage.log().is_empty());
        assert!(reopened.storage.snapshot().is_none());
        assert_eq!(reopened.current_term(), 0);
        assert_eq!(reopened.storage.voted_for(), None);
        assert_eq!(reopened.commit_index, 0);
        assert_eq!(reopened.last_applied, 0);
        let mut reopened_list = String::from("Today");
        apply_renames(&mut reopened_list, reopened.step(Event::ElectionTimeout));
        assert_eq!(reopened_list, "Today");
    }
}
