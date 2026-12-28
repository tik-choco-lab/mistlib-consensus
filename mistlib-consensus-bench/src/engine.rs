//! One interface over the engines. Adapters call the unmodified sans-IO state
//! machines and encode messages with bincode, as the transports do.

use mistlib_consensus_core::state::decode_membership;
use mistlib_consensus_core::state::MAX_LEARNERS;
use mistlib_consensus_core::{
    Event, LogEntry, MemoryStorage, NodeId, Output, RaftConfig, RaftMembership, RaftMessage,
    RaftState, Role,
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
    /// The engine stored this many bytes that later acts depend on.
    Persisted { bytes: usize },
    /// Something worth counting happened, such as proof of a double vote.
    Count(&'static str),
}

/// How a node behaves.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Conduct {
    Correct,
    /// Signs with invalid signatures.
    BadSignature,
    /// One of two copies with the same key.
    Twin,
    /// The other copy, which has to propose something else.
    SecondTwin,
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
    /// Loses everything but the durable state, like a process that is killed
    /// and started again. Returns the sequence it resumes after.
    fn restart(&mut self) -> Result<u64, &'static str> {
        Err("this engine has no durable state")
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
    shape: (usize, usize),
    /// Log index of the last applied command, and its number among commands.
    applied: (u64, u64),
}

impl RaftEngine {
    /// Voters are limited to 64 by the core. So are learners, unless the
    /// `raft-eval-learners` feature raises `MAX_LEARNERS`.
    pub const MAX_VOTERS: usize = 64;

    /// The first `voters` of `n` nodes vote, the others are learners.
    pub fn new(me: usize, n: usize, voters: usize, seed: u64) -> Self {
        Self {
            state: Self::load(me, n, voters, MemoryStorage::new()),
            config: RaftConfig::default(),
            rng: Rng(seed ^ (me as u64) << 32),
            reset_since_armed: false,
            shape: (n, voters),
            applied: (0, 0),
        }
    }

    fn load(
        me: usize,
        n: usize,
        voters: usize,
        storage: MemoryStorage,
    ) -> RaftState<MemoryStorage> {
        let genesis = RaftMembership {
            voters: (0..voters).map(node_id).collect(),
            joint_voters: None,
            learners: (voters..n).map(node_id).collect(),
        };
        RaftState::with_membership(node_id(me), genesis, storage).expect("valid membership")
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
                Output::ApplyCommitted { entries } => {
                    let numbered = entries
                        .into_iter()
                        .map(|e| (self.number(e.index), e.command));
                    acts.push(Act::Commit(numbered.collect()));
                }
                Output::ResetElectionTimer => self.reset_since_armed = true,
                _ => {}
            }
        }
    }

    /// The number of the command at `index`. Entries that Raft keeps to itself
    /// do not count, but a command that was left out does and shows as a gap.
    fn number(&mut self, index: u64) -> u64 {
        use mistlib_consensus_core::RaftStorage;
        let (last, number) = self.applied;
        let log = self.state.storage.log();
        let internal = (last + 1..index)
            .filter(|i| decode_membership(&log[*i as usize - 1].command).is_some())
            .count() as u64;
        self.applied = (index, number + index.saturating_sub(last + internal));
        self.applied.1
    }

    fn step(&mut self, event: Event) -> Vec<Act> {
        let mut acts = Vec::new();
        let mut outputs = self.state.step(event);
        // The core sends in the random order of a hash set. A fixed order
        // makes runs repeatable and changes nothing for the receivers.
        for sends in outputs.chunk_by_mut(|a, b| {
            matches!(
                (a, b),
                (Output::SendMessage { .. }, Output::SendMessage { .. })
            )
        }) {
            sends.sort_by_key(|o| match o {
                Output::SendMessage { to, .. } => index(to),
                _ => 0,
            });
        }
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

    /// The log, term and vote survive; the commit index does not, so the
    /// whole log is applied again.
    fn restart(&mut self) -> Result<u64, &'static str> {
        let me = index(&self.state.id);
        let storage = std::mem::take(&mut self.state.storage);
        self.state = Self::load(me, self.shape.0, self.shape.1, storage);
        self.reset_since_armed = false;
        self.applied = (0, 0);
        Ok(0)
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
    use crate::crypto::{CountingCrypto, Registry};
    use mistlib_consensus_core::hotstuff::message::{
        Block, BlockHash, HotStuffMessage, QuorumCert, ViewNumber,
    };
    use mistlib_consensus_core::hotstuff::state::{Event, HotStuffState, Output, PacemakerConfig};
    use mistlib_consensus_core::hotstuff::storage::{BlockStore, MemoryBlockStore};
    use std::sync::Mutex;

    type Slot = Arc<Mutex<Option<MemoryBlockStore>>>;

    /// Hands its content back when the engine that owns it is dropped, as the
    /// engine does not give its store away.
    struct Returned {
        store: MemoryBlockStore,
        slot: Slot,
    }

    impl Drop for Returned {
        fn drop(&mut self) {
            *self.slot.lock().unwrap() = Some(std::mem::take(&mut self.store));
        }
    }

    impl BlockStore for Returned {
        fn put_block(&mut self, block: Block) {
            self.store.put_block(block);
        }
        fn get_block(&self, hash: &BlockHash) -> Option<&Block> {
            self.store.get_block(hash)
        }
        fn last_voted_view(&self) -> ViewNumber {
            self.store.last_voted_view()
        }
        fn set_last_voted_view(&mut self, view: ViewNumber) {
            self.store.set_last_voted_view(view);
        }
        fn locked_qc(&self) -> QuorumCert {
            self.store.locked_qc()
        }
        fn set_locked_qc(&mut self, qc: QuorumCert) {
            self.store.set_locked_qc(qc);
        }
        fn high_qc(&self) -> QuorumCert {
            self.store.high_qc()
        }
        fn set_high_qc(&mut self, qc: QuorumCert) {
            self.store.set_high_qc(qc);
        }
    }

    pub struct HotStuffEngine {
        state: HotStuffState<Returned, CountingCrypto>,
        slot: Slot,
        me: usize,
        n: usize,
        registry: Registry,
        corrupt: bool,
        timeout_ms: Option<u64>,
    }

    impl HotStuffEngine {
        pub fn new(
            me: usize,
            n: usize,
            registry: Registry,
            corrupt: bool,
            timeout_ms: Option<u64>,
        ) -> Self {
            let slot = Slot::default();
            let store = Returned {
                store: MemoryBlockStore::new(),
                slot: slot.clone(),
            };
            let crypto = CountingCrypto::new(me, registry.clone(), corrupt);
            Self {
                state: Self::load(me, n, store, crypto, timeout_ms),
                slot,
                me,
                n,
                registry,
                corrupt,
                timeout_ms,
            }
        }

        fn load(
            me: usize,
            n: usize,
            store: Returned,
            crypto: CountingCrypto,
            timeout_ms: Option<u64>,
        ) -> HotStuffState<Returned, CountingCrypto> {
            let mut config = PacemakerConfig::default();
            if let Some(ms) = timeout_ms {
                config.base_timeout_ms = ms;
            }
            let validators = (0..n).map(node_id).collect();
            HotStuffState::new(node_id(me), validators, store, crypto, config)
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

        /// Blocks, votes and certificates survive. The committed height is not
        /// part of the store, so the chain is executed again.
        fn restart(&mut self) -> Result<u64, &'static str> {
            let blank = Self::new(
                self.me,
                self.n,
                self.registry.clone(),
                self.corrupt,
                self.timeout_ms,
            );
            let slot = std::mem::replace(self, blank).slot;
            let store = slot.lock().unwrap().take().expect("returned store");
            let store = Returned {
                store,
                slot: self.slot.clone(),
            };
            let crypto = CountingCrypto::new(self.me, self.registry.clone(), self.corrupt);
            self.state = Self::load(self.me, self.n, store, crypto, self.timeout_ms);
            Ok(0)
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
    /// The evaluation-only prototype, which has no limit on voters.
    #[cfg(feature = "hotstuff")]
    Proto,
    /// The `bft` engine of the core crate.
    #[cfg(feature = "bft")]
    Bft,
}

impl Kind {
    pub fn parse(name: &str) -> Option<Self> {
        match name {
            "raft" => Some(Self::Raft),
            #[cfg(feature = "hotstuff")]
            "hotstuff" => Some(Self::HotStuff),
            #[cfg(feature = "hotstuff")]
            "bft-proto" => Some(Self::Proto),
            #[cfg(feature = "bft")]
            "bft" => Some(Self::Bft),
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
            #[cfg(feature = "bft")]
            Self::Bft => "bft",
        }
    }

    /// Modelled cost of one verification, close to what `calibrate` prints.
    /// The `bft` engine checks more strictly and decodes the key every time.
    pub fn verify_ns(self) -> u64 {
        match self {
            #[cfg(feature = "bft")]
            Self::Bft => 30_000,
            _ => 25_000,
        }
    }

    /// Faults of its own fault model that `n` nodes tolerate.
    pub fn max_faults(self, n: usize) -> usize {
        match self {
            Self::Raft => (n - 1) / 2,
            #[cfg(any(feature = "hotstuff", feature = "bft"))]
            _ => (n - 1) / 3,
        }
    }
}

/// What the engines of one cluster have in common.
#[derive(Clone, Debug)]
pub struct Setup {
    pub kind: Kind,
    pub n: usize,
    /// Nodes that vote; the rest only follow. HotStuff needs all to vote.
    pub voters: usize,
    pub seed: u64,
    pub timeout_ms: Option<u64>,
    /// Where the `bft` engine keeps its files. In memory without it.
    pub store: Option<std::path::PathBuf>,
}

/// Builds engines of one cluster.
pub struct Factory {
    setup: Setup,
    #[cfg(feature = "hotstuff")]
    registry: crate::crypto::Registry,
    #[cfg(feature = "bft")]
    cluster: Option<crate::bft_engine::Cluster>,
}

impl Factory {
    pub fn new(setup: Setup) -> Result<Self, String> {
        let Setup {
            kind, n, voters, ..
        } = setup;
        if n == 0 || n > 9999 || voters == 0 || voters > n {
            return Err("node count must be 1..=9999, with 1..=n voters".into());
        }
        let learners = n - voters;
        match kind {
            Kind::Raft => {
                const MAX: usize = RaftEngine::MAX_VOTERS;
                if voters > MAX || learners > MAX_LEARNERS {
                    return Err(format!(
                        "raft supports at most {MAX} voters and {MAX_LEARNERS} learners"
                    ));
                }
            }
            #[cfg(feature = "hotstuff")]
            Kind::HotStuff | Kind::Proto if learners > 0 => {
                return Err(format!("{} has no learners", kind.name()));
            }
            #[cfg(any(feature = "hotstuff", feature = "bft"))]
            _ => {}
        }
        #[cfg(feature = "bft")]
        let stored = kind == Kind::Bft;
        #[cfg(not(feature = "bft"))]
        let stored = false;
        if setup.store.is_some() && !stored {
            return Err("only the bft engine has a file store".into());
        }
        Ok(Self {
            #[cfg(feature = "hotstuff")]
            registry: crate::crypto::registry(&(0..n).map(node_id).collect::<Vec<_>>()),
            #[cfg(feature = "bft")]
            cluster: match kind {
                Kind::Bft => Some(crate::bft_engine::Cluster::new(n, voters)?),
                _ => None,
            },
            setup,
        })
    }

    #[cfg_attr(
        not(any(feature = "hotstuff", feature = "bft")),
        allow(unused_variables)
    )]
    pub fn build(&self, me: usize, conduct: Conduct) -> Box<dyn Engine> {
        let s = &self.setup;
        #[cfg(feature = "hotstuff")]
        let corrupt = conduct == Conduct::BadSignature;
        match s.kind {
            Kind::Raft => Box::new(RaftEngine::new(me, s.n, s.voters, s.seed)),
            #[cfg(feature = "hotstuff")]
            Kind::HotStuff => Box::new(HotStuffEngine::new(
                me,
                s.n,
                self.registry.clone(),
                corrupt,
                s.timeout_ms,
            )),
            #[cfg(feature = "hotstuff")]
            Kind::Proto => {
                let crypto = crate::crypto::CountingCrypto::new(me, self.registry.clone(), corrupt);
                Box::new(ProtoEngine::new(me, s.n, crypto, s.timeout_ms))
            }
            #[cfg(feature = "bft")]
            Kind::Bft => Box::new(crate::bft_engine::BftEngine::new(
                me,
                self.cluster.as_ref().expect("built for this engine"),
                s.timeout_ms,
                conduct,
                s.store.clone(),
            )),
        }
    }
}

/// `(signed, verified)` on this thread; zero without the BFT engines.
pub fn crypto_ops() -> (u64, u64) {
    let ops = [
        #[cfg(feature = "hotstuff")]
        crate::crypto::ops(),
        #[cfg(feature = "bft")]
        mistlib_consensus_core::bft::crypto::op_count::get(),
        (0, 0),
    ];
    ops.iter().fold((0, 0), |sum, o| (sum.0 + o.0, sum.1 + o.1))
}
