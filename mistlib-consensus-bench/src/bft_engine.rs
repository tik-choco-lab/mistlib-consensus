//! Adapter for the `bft` engine of the core crate. Carries out its effects in
//! the order of `BftNode`: a record is stored before the messages after it.

use crate::client::{encode, EVIL};
use crate::engine::{index, node_id, Act, Conduct, Engine, TIMER_SLOTS};
use mistlib_consensus_core::bft::storage::{load_block, recover};
use mistlib_consensus_core::bft::{self, *};
use mistlib_consensus_native::bft::FileStore;
use std::future::Future;
use std::path::PathBuf;
use std::sync::Arc;

/// As in the driver of the core crate.
const BLOCKS_PER_REPLY: u64 = 16;
const CATCH_UP_BYTES: usize = 4 * 1024 * 1024;

/// Dummy keys, sorted so that node `i` is number `i` in the rotation.
pub struct Cluster {
    keys: Vec<ValidatorKey>,
    genesis: Genesis,
}

impl Cluster {
    /// The first `voters` of `n` nodes vote, the others only follow.
    pub fn new(n: usize, voters: usize) -> Result<Self, String> {
        let key = |i: usize| {
            let mut seed = [0x42; 32];
            seed[..8].copy_from_slice(&(i as u64).to_le_bytes());
            ValidatorKey::insecure_from_seed(seed)
        };
        let mut keys: Vec<_> = (0..n).map(key).collect();
        keys[..voters].sort_by_key(ValidatorKey::id);
        let ids = keys[..voters].iter().map(ValidatorKey::id).collect();
        let genesis = Genesis::new("bench", ids).map_err(|e| e.to_string())?;
        Ok(Self { keys, genesis })
    }
}

enum Store {
    Memory(VolatileStore),
    File(Arc<FileStore>, tokio::runtime::Runtime),
}

impl Store {
    fn run<T>(&self, work: impl AsyncFnOnce(&dyn DurableStore) -> T) -> T {
        match self {
            // The memory store never waits, so one poll is enough.
            Self::Memory(store) => {
                let mut context = std::task::Context::from_waker(std::task::Waker::noop());
                match std::pin::pin!(work(store)).poll(&mut context) {
                    std::task::Poll::Ready(value) => value,
                    std::task::Poll::Pending => unreachable!("the memory store waited"),
                }
            }
            Self::File(store, runtime) => runtime.block_on(work(&**store)),
        }
    }
}

pub struct BftEngine {
    engine: bft::Engine,
    key: ValidatorKey,
    genesis: Genesis,
    config: BftConfig,
    store: Store,
    number: u64,
    peers: Vec<usize>,
    timers: [Option<TimerId>; TIMER_SLOTS],
    conduct: Conduct,
    halted: bool,
    /// The command only the second twin knows, and how many there were.
    evil: Option<Vec<u8>>,
    evil_count: u64,
}

impl BftEngine {
    /// Stores its records under `dir`, or in memory without one.
    pub fn new(
        me: usize,
        cluster: &Cluster,
        timeout_ms: Option<u64>,
        conduct: Conduct,
        dir: Option<PathBuf>,
    ) -> Self {
        let mut config = BftConfig::default();
        if let Some(ms) = timeout_ms {
            config.propose_ms = ms;
            config.propose_step_ms = ms / 2;
            config.vote_ms = ms / 2;
            config.vote_step_ms = ms / 4;
        }
        let store = match dir {
            None => Store::Memory(VolatileStore::new()),
            Some(dir) => Store::File(
                Arc::new(FileStore::open(dir.join(node_id(me).0)).expect("usable store")),
                tokio::runtime::Builder::new_current_thread()
                    .build()
                    .expect("runtime"),
            ),
        };
        let genesis = cluster.genesis.clone();
        let key = cluster.keys[me].clone();
        let voters = genesis.validators().len();
        let peers = (0..cluster.keys.len())
            .filter(|&i| i != me && (i < voters || me < voters))
            .collect();
        Self {
            engine: Self::load(&store, &genesis, &key, &config),
            key,
            genesis,
            config,
            store,
            number: me as u64,
            peers,
            timers: [None; TIMER_SLOTS],
            conduct,
            halted: false,
            evil: None,
            evil_count: 0,
        }
    }

    fn load(
        store: &Store,
        genesis: &Genesis,
        key: &ValidatorKey,
        config: &BftConfig,
    ) -> bft::Engine {
        let recovered = store
            .run(async |store| recover(store, genesis).await)
            .expect("readable store");
        bft::Engine::new(key.clone(), config.clone(), Arc::new(AcceptAll), recovered)
    }

    fn encode(&self, message: Message) -> (Arc<[u8]>, &'static str) {
        let message = match self.conduct {
            Conduct::BadSignature => self.spoil(message),
            _ => message,
        };
        let kind = match &message {
            Message::Command(_) => "command",
            Message::Reconfigure(_) => "reconfigure",
            Message::Proposal(_) => "proposal",
            Message::Votes(_) => "votes",
            Message::Quorum(_) | Message::ValidBlock { .. } => "quorum",
            Message::Status(_) => "status",
            Message::Committed(_) => "committed",
        };
        let bytes = message.encode(&self.genesis.cluster());
        (bytes.expect("encodable message").into(), kind)
    }

    /// Signs this node's own votes and proposals with a foreign key.
    fn spoil(&self, message: Message) -> Message {
        let cluster = &self.genesis.cluster();
        let wrong = ValidatorKey::insecure_from_seed([0xee; 32]);
        let spoiled = |mut votes: Vec<Vote>| {
            for vote in votes.iter_mut().filter(|v| v.voter == self.key.id()) {
                let position = (vote.epoch, vote.height, vote.round);
                *vote = Vote {
                    voter: vote.voter,
                    ..Vote::sign_unchecked(cluster, &wrong, vote.kind, position, vote.block)
                };
            }
            votes
        };
        match message {
            Message::Votes(votes) => Message::Votes(spoiled(votes)),
            Message::Quorum(votes) => Message::Quorum(spoiled(votes)),
            Message::ValidBlock { block, prevotes } => Message::ValidBlock {
                block,
                prevotes: spoiled(prevotes),
            },
            Message::Committed(c) => Message::Committed(CommittedBlock {
                precommits: spoiled(c.precommits),
                ..c
            }),
            Message::Proposal(p) if p.header.proposer == self.key.id() => {
                let (round, valid_round) = (p.header.round, p.header.valid_round);
                let mut p = Proposal::sign_unchecked(cluster, &wrong, round, valid_round, p.block);
                p.header.proposer = self.key.id();
                Message::Proposal(p)
            }
            other => other,
        }
    }

    /// Removes what this node signed. A twin would otherwise notice the other
    /// copy and stop, as the engine should but an attacker would not.
    fn hide_own(&self, message: &mut Message) -> bool {
        let me = self.key.id();
        match message {
            Message::Proposal(p) => return p.header.proposer != me,
            Message::Votes(votes) | Message::Quorum(votes) => votes.retain(|v| v.voter != me),
            Message::ValidBlock { prevotes, .. } => prevotes.retain(|v| v.voter != me),
            _ => {}
        }
        true
    }

    fn convert(&mut self, effects: Vec<Effect>) -> Vec<Act> {
        let mut acts = Vec::new();
        for effect in effects {
            // The second twin keeps its own command to itself.
            if let Effect::Send { message, .. } | Effect::Broadcast(message) = &effect {
                if matches!(message, Message::Command(c) if Some(&c.data) == self.evil.as_ref()) {
                    continue;
                }
            }
            match effect {
                Effect::Persist(record) => {
                    let writes = record.writes().expect("encodable record");
                    let bytes = writes.iter().map(|w| w.key.len() + w.value.len()).sum();
                    self.store
                        .run(async |store| store.commit(writes).await)
                        .expect("writable store");
                    acts.push(Act::Persisted { bytes });
                    if let Some((stored, _)) = record.decided {
                        let commands = stored.committed.block.commands().iter();
                        let entries: Vec<_> = (stored.first_sequence..)
                            .zip(commands.map(|c| c.data.clone()))
                            .collect();
                        if entries
                            .iter()
                            .any(|(_, data)| Some(data) == self.evil.as_ref())
                        {
                            self.evil = None;
                        }
                        if !entries.is_empty() {
                            acts.push(Act::Commit(entries));
                        }
                    }
                }
                Effect::Send { to, message } => {
                    let (bytes, kind) = self.encode(message);
                    let to = index(&to);
                    acts.push(Act::Send { to, bytes, kind });
                }
                Effect::Broadcast(message) => {
                    if self.evil.is_some() && matches!(message, Message::Proposal(_)) {
                        acts.push(Act::Count("evil_proposals"));
                    }
                    let (bytes, kind) = self.encode(message);
                    acts.push(Act::Broadcast { bytes, kind });
                }
                Effect::ServeBlocks { to, from_height } => {
                    let mut served = 0;
                    for height in from_height..from_height + BLOCKS_PER_REPLY {
                        let stored = self
                            .store
                            .run(async |store| load_block(store, height).await)
                            .expect("readable store");
                        let Some(stored) = stored else { break };
                        served += stored
                            .committed
                            .block
                            .commands()
                            .iter()
                            .map(|c| c.nonce.len() + 8 + c.data.len())
                            .sum::<usize>();
                        let (bytes, kind) = self.encode(Message::Committed(stored.committed));
                        let to = index(&to);
                        acts.push(Act::Send { to, bytes, kind });
                        if served > CATCH_UP_BYTES {
                            break;
                        }
                    }
                }
                Effect::SetTimer { id, after_ms } => {
                    let slot = match id {
                        TimerId::Status => 3,
                        TimerId::Round { kind, .. } => kind as usize,
                    };
                    self.timers[slot] = Some(id);
                    acts.push(Act::SetTimer {
                        slot,
                        after_us: after_ms * 1000,
                    });
                }
                Effect::Decided { .. } => {}
                Effect::Misbehavior(_) => acts.push(Act::Count("evidence")),
                Effect::Halted(_) => {
                    self.halted = true;
                    acts.push(Act::Count("halted"));
                }
            }
        }
        acts
    }

    fn step(&mut self, input: Input) -> Vec<Act> {
        let effects = self.engine.step(input);
        let mut acts = self.convert(effects);
        acts.extend(self.tempt());
        acts
    }

    /// Takes a decided block as it is and forgets the votes of its height. A
    /// correct engine would stop at the votes of the other copy in it.
    fn follow(&mut self, committed: CommittedBlock) -> Vec<Act> {
        let tip = self.engine.tip().clone();
        let block = &committed.block;
        if (block.height, block.parent) != (tip.height + 1, tip.block) {
            return Vec::new();
        }
        let next = bft::storage::Tip {
            height: block.height,
            block: block.id(&tip.cluster),
            next_sequence: tip.next_sequence + block.commands().len() as u64,
            ..tip
        };
        let record = bft::storage::PersistRecord {
            safety: SafetyRecord::new(next.cluster, next.validators.epoch, next.height + 1),
            decided: Some((
                bft::storage::StoredBlock {
                    first_sequence: tip.next_sequence,
                    committed,
                },
                next,
            )),
        };
        let writes = record.writes().expect("encodable record");
        self.store
            .run(async |store| store.commit(writes).await)
            .expect("writable store");
        self.restart().expect("durable engine");
        self.halted = false;
        self.evil = None;
        self.start()
    }

    /// Always keeps one command waiting that the other copy does not have, so
    /// that the two never propose the same block.
    fn tempt(&mut self) -> Vec<Act> {
        if self.conduct != Conduct::SecondTwin || self.halted || self.evil.is_some() {
            return Vec::new();
        }
        self.evil_count += 1;
        let command = encode(EVIL | self.number << 32 | self.evil_count, 128);
        self.evil = Some(command.clone());
        self.propose(vec![command])
    }
}

impl Engine for BftEngine {
    fn start(&mut self) -> Vec<Act> {
        let mut effects = self.engine.start();
        for &peer in &self.peers {
            effects.extend(self.engine.step(Input::PeerConnected(node_id(peer))));
        }
        let mut acts = self.convert(effects);
        acts.extend(self.tempt());
        acts
    }

    fn on_message(&mut self, from: usize, bytes: &[u8]) -> Vec<Act> {
        let Ok(mut message) = Message::decode(&self.genesis.cluster(), bytes) else {
            return Vec::new();
        };
        if matches!(self.conduct, Conduct::Twin | Conduct::SecondTwin) {
            if let Message::Committed(c) = message {
                return self.follow(c);
            }
            if !self.hide_own(&mut message) {
                return Vec::new();
            }
        }
        self.step(Input::Received {
            from: node_id(from),
            message,
        })
    }

    fn on_timer(&mut self, slot: usize) -> Vec<Act> {
        match self.timers[slot].take() {
            Some(id) => self.step(Input::Timer(id)),
            None => Vec::new(),
        }
    }

    /// Any node takes commands and passes them on, as in `BftNode::submit`.
    fn propose(&mut self, commands: Vec<Vec<u8>>) -> Vec<Act> {
        let mut acts = Vec::new();
        for data in commands {
            // Handing a command out again must not make it a new one.
            let mut nonce = [0; 16];
            nonce[..8].copy_from_slice(&data[..8]);
            match self.engine.submit(Command { nonce, data }) {
                Ok((_, effects)) => acts.extend(self.convert(effects)),
                Err(_) => acts.push(Act::Count("refused")),
            }
        }
        acts
    }

    fn accepts_now(&self) -> bool {
        !self.halted
    }

    fn is_leader(&self) -> bool {
        self.engine.progress().proposer == self.key.id()
    }

    fn restart(&mut self) -> Result<u64, &'static str> {
        self.engine = Self::load(&self.store, &self.genesis, &self.key, &self.config);
        self.timers = [None; TIMER_SLOTS];
        Ok(self.engine.progress().last_sequence)
    }
}

/// Seconds needed to open a file store with `heights` decided blocks of one
/// 128-byte command, and the size of its log in bytes.
pub fn measure_recovery(heights: u64, voters: usize, dir: PathBuf) -> Result<(f64, u64), String> {
    let cluster = Cluster::new(voters, voters)?;
    let mut nodes: Vec<_> = (0..voters)
        .map(|i| BftEngine::new(i, &cluster, None, Conduct::Correct, None))
        .collect();
    let mut queue = std::collections::VecDeque::new();
    let spread = |queue: &mut std::collections::VecDeque<_>, from: usize, acts: Vec<Act>| {
        for act in acts {
            match act {
                Act::Send { to, bytes, .. } => queue.push_back((from, to, bytes)),
                Act::Broadcast { bytes, .. } => {
                    for to in (0..voters).filter(|&to| to != from) {
                        queue.push_back((from, to, bytes.clone()));
                    }
                }
                _ => {}
            }
        }
    };
    for (i, node) in nodes.iter_mut().enumerate() {
        spread(&mut queue, i, node.start());
    }
    let mut next = 0;
    while nodes[0].engine.tip().height < heights {
        let Some((from, to, bytes)) = queue.pop_front() else {
            spread(&mut queue, 0, nodes[0].propose(vec![encode(next, 128)]));
            next += 1;
            continue;
        };
        spread(&mut queue, to, nodes[to].on_message(from, &bytes));
    }

    // Copies the records in few large writes; only reading them is measured.
    let Store::Memory(memory) = &nodes[0].store else {
        unreachable!("built without a directory")
    };
    let runtime = tokio::runtime::Builder::new_current_thread()
        .build()
        .map_err(|e| e.to_string())?;
    let height = nodes[0].engine.tip().height;
    let keys = (1..=height)
        .map(|h| format!("block/{h:020}"))
        .chain(["safety".into(), "tip".into()]);
    runtime.block_on(async {
        let file = FileStore::open(&dir).map_err(|e| e.to_string())?;
        let mut writes = Vec::new();
        for key in keys {
            let value = memory.get(&key).await.map_err(|e| e.to_string())?;
            writes.push(StoreWrite {
                value: value.ok_or(format!("{key} is missing"))?,
                key,
            });
            if writes.len() == 1000 {
                let full = std::mem::take(&mut writes);
                file.commit(full).await.map_err(|e| e.to_string())?;
            }
        }
        file.commit(writes).await.map_err(|e| e.to_string())
    })?;
    let bytes = std::fs::metadata(dir.join("log")).map_err(|e| e.to_string())?;

    let start = std::time::Instant::now();
    let store = Store::File(
        Arc::new(FileStore::open(&dir).map_err(|e| e.to_string())?),
        runtime,
    );
    let first = &nodes[0];
    let engine = BftEngine::load(&store, &first.genesis, &first.key, &first.config);
    let elapsed = start.elapsed().as_secs_f64();
    if engine.tip().height != height {
        return Err("the store did not come back complete".into());
    }
    Ok((elapsed, bytes.len()))
}
