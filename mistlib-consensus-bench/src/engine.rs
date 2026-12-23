//! One interface over the engines. Adapters call the unmodified sans-IO state
//! machines and encode messages with bincode, as the transports do.

use mistlib_consensus_core::{
    Event, LogEntry, MemoryStorage, NodeId, Output, RaftConfig, RaftMessage, RaftState, Role,
};
use std::sync::Arc;

pub const TIMER_SLOTS: usize = 4;

#[derive(Debug)]
pub enum Act {
    Send {
        to: usize,
        bytes: Arc<[u8]>,
        kind: &'static str,
    },
    /// To every other node.
    Broadcast {
        bytes: Arc<[u8]>,
        kind: &'static str,
    },
    /// Arms the timer in `slot`, replacing an earlier one in the same slot.
    SetTimer { slot: usize, after_us: u64 },
    /// `(sequence, command)`; sequences start at 1 without gaps.
    Commit(Vec<(u64, Vec<u8>)>),
    /// The node is about to propose; answer with [`Engine::propose`].
    WantCommands,
}

pub trait Engine: Send {
    fn start(&mut self) -> Vec<Act>;
    fn on_message(&mut self, from: usize, bytes: &[u8]) -> Vec<Act>;
    fn on_timer(&mut self, slot: usize) -> Vec<Act>;
    fn propose(&mut self, commands: Vec<Vec<u8>>) -> Vec<Act>;
    /// Whether commands may be proposed at any time, not only on
    /// [`Act::WantCommands`].
    fn accepts_now(&self) -> bool {
        false
    }
    fn is_leader(&self) -> bool;
    /// A forged message telling the receiver to commit `command`, for engines
    /// that do not authenticate the content.
    fn forge(&self, _command: Vec<u8>) -> Option<Vec<u8>> {
        None
    }
}

pub fn node_id(i: usize) -> NodeId {
    NodeId(format!("v{i:04}"))
}

pub fn index(id: &NodeId) -> usize {
    id.0[1..].parse().expect("harness node id")
}

fn encode<M: serde::Serialize>(msg: &M) -> Arc<[u8]> {
    bincode::serialize(msg).expect("encodable message").into()
}

/// Deterministic random numbers (splitmix64).
#[derive(Clone)]
pub struct Rng(pub u64);

impl Rng {
    pub fn next_u64(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }

    /// Uniform in `0..=max`.
    pub fn up_to(&mut self, max: u64) -> u64 {
        self.next_u64() % (max + 1)
    }
}

const ELECTION: usize = 0;
const HEARTBEAT: usize = 1;

/// Raft with the timer behaviour of `RaftNode`: an election timer that was
/// reset while sleeping starts a new sleep instead of being cancelled.
pub struct RaftEngine {
    state: RaftState<MemoryStorage>,
    config: RaftConfig,
    rng: Rng,
    reset_since_armed: bool,
}

impl RaftEngine {
    /// Voters are limited to 64 by the core.
    pub const MAX_VOTERS: usize = 64;

    pub fn new(me: usize, n: usize, seed: u64) -> Self {
        let peers = (0..n).filter(|&i| i != me).map(node_id).collect();
        Self {
            state: RaftState::new(node_id(me), peers, MemoryStorage::new()),
            config: RaftConfig::default(),
            rng: Rng(seed ^ (me as u64) << 32),
            reset_since_armed: false,
        }
    }

    fn arm_election(&mut self) -> Act {
        self.reset_since_armed = false;
        let spread = self.config.election_timeout_max_ms - self.config.election_timeout_min_ms;
        Act::SetTimer {
            slot: ELECTION,
            after_us: self.config.election_timeout_min_ms * 1000 + self.rng.up_to(spread * 1000),
        }
    }

    fn arm_heartbeat(&self) -> Act {
        Act::SetTimer {
            slot: HEARTBEAT,
            after_us: self.config.heartbeat_interval_ms * 1000,
        }
    }

    fn convert(&mut self, outputs: Vec<Output>, acts: &mut Vec<Act>) {
        for output in outputs {
            match output {
                Output::SendMessage { to, msg } => acts.push(Act::Send {
                    to: index(&to),
                    bytes: encode(&msg),
                    kind: match msg {
                        RaftMessage::RequestVote { .. }
                        | RaftMessage::RequestVoteResponse { .. } => "election",
                        RaftMessage::AppendEntries { ref entries, .. } if entries.is_empty() => {
                            "heartbeat"
                        }
                        RaftMessage::AppendEntries { .. } => "append",
                        _ => "response",
                    },
                }),
                Output::ApplyCommitted { entries } => acts.push(Act::Commit(
                    entries.into_iter().map(|e| (e.index, e.command)).collect(),
                )),
                Output::ResetElectionTimer => self.reset_since_armed = true,
                _ => {}
            }
        }
    }

    fn step(&mut self, event: Event) -> Vec<Act> {
        let mut acts = Vec::new();
        let outputs = self.state.step(event);
        self.convert(outputs, &mut acts);
        acts
    }
}

impl Engine for RaftEngine {
    fn start(&mut self) -> Vec<Act> {
        vec![self.arm_election(), self.arm_heartbeat()]
    }

    fn on_message(&mut self, from: usize, bytes: &[u8]) -> Vec<Act> {
        match bincode::deserialize(bytes) {
            Ok(msg) => self.step(Event::Message {
                from: node_id(from),
                msg,
            }),
            Err(_) => Vec::new(),
        }
    }

    fn on_timer(&mut self, slot: usize) -> Vec<Act> {
        if slot == HEARTBEAT {
            let mut acts = self.step(Event::HeartbeatTimeout);
            acts.push(self.arm_heartbeat());
            return acts;
        }
        let mut acts = if self.reset_since_armed {
            Vec::new()
        } else {
            self.step(Event::ElectionTimeout)
        };
        acts.push(self.arm_election());
        acts
    }

    fn propose(&mut self, commands: Vec<Vec<u8>>) -> Vec<Act> {
        commands
            .into_iter()
            .flat_map(|command| self.step(Event::ClientPropose { command }))
            .collect()
    }

    fn accepts_now(&self) -> bool {
        self.is_leader()
    }

    fn is_leader(&self) -> bool {
        self.state.role == Role::Leader
    }

    fn forge(&self, command: Vec<u8>) -> Option<Vec<u8>> {
        use mistlib_consensus_core::RaftStorage;
        let prev = self.state.commit_index;
        let term = self.state.current_term() + 1000;
        let msg = RaftMessage::AppendEntries {
            term,
            leader_id: self.state.id.clone(),
            prev_log_index: prev,
            prev_log_term: self.state.storage.term_at(prev)?,
            entries: vec![LogEntry {
                term,
                index: prev + 1,
                command,
            }],
            leader_commit: prev + 1,
        };
        bincode::serialize(&msg).ok()
    }
}

#[cfg(feature = "hotstuff")]
pub use bft::{HotStuffEngine, ProtoEngine};

#[cfg(feature = "hotstuff")]
mod bft {
    use super::*;
    use crate::bft_proto::{Effect, Input, ProtoConfig, ProtoState, Timer};
    use crate::crypto::CountingCrypto;
    use mistlib_consensus_core::hotstuff::message::HotStuffMessage;
    use mistlib_consensus_core::hotstuff::state::{Event, HotStuffState, Output, PacemakerConfig};
    use mistlib_consensus_core::hotstuff::storage::MemoryBlockStore;

    pub struct HotStuffEngine {
        state: HotStuffState<MemoryBlockStore, CountingCrypto>,
    }

    impl HotStuffEngine {
        pub fn new(me: usize, n: usize, crypto: CountingCrypto, timeout_ms: Option<u64>) -> Self {
            let mut config = PacemakerConfig::default();
            if let Some(ms) = timeout_ms {
                config.base_timeout_ms = ms;
            }
            Self {
                state: HotStuffState::new(
                    node_id(me),
                    (0..n).map(node_id).collect(),
                    MemoryBlockStore::new(),
                    crypto,
                    config,
                ),
            }
        }

        fn convert(outputs: Vec<Output>) -> Vec<Act> {
            let kind = |msg: &HotStuffMessage| match msg {
                HotStuffMessage::Proposal { .. } => "proposal",
                HotStuffMessage::Vote { .. } => "vote",
                HotStuffMessage::NewView { .. } => "new-view",
                _ => "block-sync",
            };
            // Commands queued after this node proposed would wait for its next
            // turn, a whole rotation later, so do not ask for them then.
            let proposed = outputs.iter().any(|o| {
                matches!(
                    o,
                    Output::Broadcast {
                        msg: HotStuffMessage::Proposal { .. }
                    }
                )
            });
            let mut acts = Vec::new();
            for output in outputs {
                match output {
                    Output::SendMessage { to, msg } => acts.push(Act::Send {
                        to: index(&to),
                        bytes: encode(&msg),
                        kind: kind(&msg),
                    }),
                    Output::Broadcast { msg } => acts.push(Act::Broadcast {
                        bytes: encode(&msg),
                        kind: kind(&msg),
                    }),
                    Output::ApplyCommitted { commands } => acts.push(Act::Commit(
                        commands
                            .into_iter()
                            .map(|c| (c.sequence, c.command))
                            .collect(),
                    )),
                    Output::BecameLeader if !proposed => acts.push(Act::WantCommands),
                    Output::ResetViewTimer { duration_ms } => acts.push(Act::SetTimer {
                        slot: 0,
                        after_us: duration_ms * 1000,
                    }),
                    Output::ScheduleSyncTick { duration_ms } => acts.push(Act::SetTimer {
                        slot: 1,
                        after_us: duration_ms * 1000,
                    }),
                    _ => {}
                }
            }
            acts
        }
    }

    impl Engine for HotStuffEngine {
        fn start(&mut self) -> Vec<Act> {
            Self::convert(self.state.bootstrap())
        }

        fn on_message(&mut self, from: usize, bytes: &[u8]) -> Vec<Act> {
            match bincode::deserialize(bytes) {
                Ok(msg) => Self::convert(self.state.step(Event::Message {
                    from: node_id(from),
                    msg,
                })),
                Err(_) => Vec::new(),
            }
        }

        fn on_timer(&mut self, slot: usize) -> Vec<Act> {
            Self::convert(self.state.step(if slot == 0 {
                Event::ViewTimeout
            } else {
                Event::SyncTick
            }))
        }

        fn propose(&mut self, commands: Vec<Vec<u8>>) -> Vec<Act> {
            commands
                .into_iter()
                .flat_map(|command| {
                    Self::convert(self.state.step(Event::ClientPropose { command }))
                })
                .collect()
        }

        fn is_leader(&self) -> bool {
            self.state.is_leader()
        }
    }

    pub struct ProtoEngine {
        state: ProtoState<CountingCrypto>,
        timers: [Option<Timer>; TIMER_SLOTS],
        wanted: Option<(u64, u32)>,
        sequence: u64,
    }

    impl ProtoEngine {
        pub fn new(me: usize, n: usize, crypto: CountingCrypto, timeout_ms: Option<u64>) -> Self {
            let mut config = ProtoConfig::default();
            if let Some(ms) = timeout_ms {
                config.propose_ms = ms;
                config.propose_step_ms = ms / 2;
                config.vote_ms = ms / 2;
                config.vote_step_ms = ms / 4;
            }
            Self {
                state: ProtoState::new(node_id(me), (0..n).map(node_id).collect(), crypto, config),
                timers: [None; TIMER_SLOTS],
                wanted: None,
                sequence: 0,
            }
        }

        fn convert(&mut self, effects: Vec<Effect>) -> Vec<Act> {
            let mut acts = Vec::new();
            for effect in effects {
                match effect {
                    Effect::Send { to, msg } => acts.push(Act::Send {
                        to: index(&to),
                        bytes: encode(&msg),
                        kind: msg.kind(),
                    }),
                    Effect::Broadcast { msg } => acts.push(Act::Broadcast {
                        bytes: encode(&msg),
                        kind: msg.kind(),
                    }),
                    Effect::SetTimer { timer, after_ms } => {
                        let slot = match timer {
                            Timer::Propose { .. } => 0,
                            Timer::Prevote { .. } => 1,
                            Timer::Precommit { .. } => 2,
                            Timer::Status => 3,
                        };
                        self.timers[slot] = Some(timer);
                        acts.push(Act::SetTimer {
                            slot,
                            after_us: after_ms * 1000,
                        });
                    }
                    Effect::NeedCommands { height, round } => {
                        self.wanted = Some((height, round));
                        acts.push(Act::WantCommands);
                    }
                    Effect::Commit { commands, .. } => {
                        let numbered: Vec<_> = commands
                            .into_iter()
                            .map(|c| {
                                self.sequence += 1;
                                (self.sequence, c)
                            })
                            .collect();
                        if !numbered.is_empty() {
                            acts.push(Act::Commit(numbered));
                        }
                    }
                }
            }
            acts
        }

        fn step(&mut self, input: Input) -> Vec<Act> {
            let effects = self.state.step(input);
            self.convert(effects)
        }
    }

    impl Engine for ProtoEngine {
        fn start(&mut self) -> Vec<Act> {
            let effects = self.state.start();
            self.convert(effects)
        }

        fn on_message(&mut self, from: usize, bytes: &[u8]) -> Vec<Act> {
            match bincode::deserialize(bytes) {
                Ok(msg) => self.step(Input::Message {
                    from: node_id(from),
                    msg,
                }),
                Err(_) => Vec::new(),
            }
        }

        fn on_timer(&mut self, slot: usize) -> Vec<Act> {
            match self.timers[slot].take() {
                Some(timer) => self.step(Input::Timer(timer)),
                None => Vec::new(),
            }
        }

        fn propose(&mut self, commands: Vec<Vec<u8>>) -> Vec<Act> {
            match self.wanted.take() {
                Some((height, round)) => self.step(Input::Commands {
                    height,
                    round,
                    commands,
                }),
                None => Vec::new(),
            }
        }

        fn is_leader(&self) -> bool {
            self.state.is_proposer()
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Kind {
    Raft,
    #[cfg(feature = "hotstuff")]
    HotStuff,
    #[cfg(feature = "hotstuff")]
    Proto,
}

impl Kind {
    pub fn parse(name: &str) -> Option<Self> {
        match name {
            "raft" => Some(Self::Raft),
            #[cfg(feature = "hotstuff")]
            "hotstuff" => Some(Self::HotStuff),
            #[cfg(feature = "hotstuff")]
            "bft-proto" => Some(Self::Proto),
            _ => None,
        }
    }

    pub fn name(self) -> &'static str {
        match self {
            Self::Raft => "raft",
            #[cfg(feature = "hotstuff")]
            Self::HotStuff => "hotstuff",
            #[cfg(feature = "hotstuff")]
            Self::Proto => "bft-proto",
        }
    }

    /// Faults of its own fault model that `n` nodes tolerate.
    pub fn max_faults(self, n: usize) -> usize {
        match self {
            Self::Raft => (n - 1) / 2,
            #[cfg(feature = "hotstuff")]
            _ => (n - 1) / 3,
        }
    }
}

/// Builds engines of one cluster.
pub struct Factory {
    kind: Kind,
    n: usize,
    seed: u64,
    #[cfg_attr(not(feature = "hotstuff"), allow(dead_code))]
    timeout_ms: Option<u64>,
    #[cfg(feature = "hotstuff")]
    registry: crate::crypto::Registry,
}

impl Factory {
    pub fn new(kind: Kind, n: usize, seed: u64, timeout_ms: Option<u64>) -> Result<Self, String> {
        if n == 0 || n > 9999 {
            return Err("node count must be 1..=9999".into());
        }
        if kind == Kind::Raft && n > RaftEngine::MAX_VOTERS {
            return Err(format!(
                "raft supports at most {} voters",
                RaftEngine::MAX_VOTERS
            ));
        }
        Ok(Self {
            kind,
            n,
            seed,
            timeout_ms,
            #[cfg(feature = "hotstuff")]
            registry: crate::crypto::registry(&(0..n).map(node_id).collect::<Vec<_>>()),
        })
    }

    pub fn build(&self, me: usize, corrupt: bool) -> Box<dyn Engine> {
        #[cfg(not(feature = "hotstuff"))]
        let _ = corrupt;
        #[cfg(feature = "hotstuff")]
        let crypto = || crate::crypto::CountingCrypto::new(me, self.registry.clone(), corrupt);
        match self.kind {
            Kind::Raft => Box::new(RaftEngine::new(me, self.n, self.seed)),
            #[cfg(feature = "hotstuff")]
            Kind::HotStuff => Box::new(HotStuffEngine::new(me, self.n, crypto(), self.timeout_ms)),
            #[cfg(feature = "hotstuff")]
            Kind::Proto => Box::new(ProtoEngine::new(me, self.n, crypto(), self.timeout_ms)),
        }
    }
}

/// `(signed, verified)` on this thread; zero without the BFT engines.
pub fn crypto_ops() -> (u64, u64) {
    #[cfg(feature = "hotstuff")]
    return crate::crypto::ops();
    #[cfg(not(feature = "hotstuff"))]
    (0, 0)
}
