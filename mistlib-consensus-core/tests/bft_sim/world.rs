//! A deterministic cluster: virtual clock, seeded network, crashes at every
//! write and an adversary that holds the keys of the faulty validators.
//!
//! The world checks the properties that must hold in *every* run, whatever
//! the faults: no two correct nodes decide different blocks, no correct node
//! ever signs two conflicting messages (even across crashes), and no command
//! is decided twice.

use crate::adversary::{Adversary, Behavior};
use futures::executor::block_on;
use mistlib_consensus_core::bft::storage::{load_block, recover};
use mistlib_consensus_core::bft::*;
use mistlib_consensus_core::NodeId;
use rand::{rngs::StdRng, Rng, SeedableRng};
use std::cmp::Reverse;
use std::collections::{BTreeMap, BTreeSet, BinaryHeap, HashMap, HashSet};
use std::sync::Arc;

#[derive(Debug, Clone, Copy)]
pub struct Network {
    pub min_delay: u64,
    pub max_delay: u64,
    pub drop: f64,
    pub duplicate: f64,
}

impl Network {
    pub const GOOD: Self = Self {
        min_delay: 5,
        max_delay: 50,
        drop: 0.0,
        duplicate: 0.0,
    };
    pub const BAD: Self = Self {
        min_delay: 1,
        max_delay: 3000,
        drop: 0.3,
        duplicate: 0.1,
    };
}

pub struct Node {
    pub key: ValidatorKey,
    pub store: VolatileStore,
    pub engine: Option<Engine>,
    /// Guards against timers and messages of an earlier life.
    life: u64,
    pub decided: Vec<BlockId>,
    pub halted: Option<HaltReason>,
    pub evidence: Vec<Evidence>,
    /// Loses the voting record on a crash; for checking the checker.
    pub forgetful: bool,
}

#[allow(clippy::large_enum_variant)] // Short-lived, and few at a time.
enum Event {
    Deliver {
        from: usize,
        to: usize,
        message: Message,
    },
    Timer {
        node: usize,
        life: u64,
        id: TimerId,
    },
    Restart(usize),
    Attack,
}

pub struct World {
    pub now: u64,
    pub rng: StdRng,
    pub genesis: Genesis,
    pub nodes: Vec<Node>,
    /// Adversary-controlled nodes; their `engine` stays `None`.
    pub adversary: Adversary,
    pub network: Network,
    /// Chance to crash around each write and each send of a correct node.
    pub crash_rate: f64,
    pub cut: BTreeSet<(usize, usize)>,
    pub config: BftConfig,
    queue: BinaryHeap<Reverse<(u64, u64)>>,
    events: HashMap<u64, Event>,
    next_event: u64,
    /// Agreement: what the first correct node decided at each height.
    pub chain: BTreeMap<u64, BlockId>,
    pub commands: HashSet<CommandId>,
    signed_votes: HashMap<(ValidatorId, u64, u32, VoteKind), Option<BlockId>>,
    signed_proposals: HashMap<(ValidatorId, u64, u32), (BlockId, Option<u32>)>,
    /// Digest of everything that happened, for the determinism check.
    pub trace: u64,
    pub violation: Option<String>,
}

pub fn node_id(i: usize) -> NodeId {
    NodeId(format!("n{i}"))
}

fn index(id: &NodeId) -> usize {
    id.0[1..].parse().unwrap()
}

pub fn key(i: usize) -> ValidatorKey {
    ValidatorKey::insecure_from_seed([i as u8 + 1; 32])
}

impl World {
    /// `n` validators, of which the last `faulty` belong to the adversary,
    /// plus `learners` further nodes.
    pub fn new(n: usize, faulty: usize, learners: usize, behavior: Behavior, seed: u64) -> Self {
        let genesis = Genesis::new("sim", (0..n).map(|i| key(i).id()).collect()).unwrap();
        let faulty_ids: Vec<_> = (n - faulty..n).collect();
        let nodes = (0..n + learners)
            .map(|i| Node {
                key: key(i),
                store: VolatileStore::new(),
                engine: None,
                life: 0,
                decided: Vec::new(),
                halted: None,
                evidence: Vec::new(),
                forgetful: false,
            })
            .collect();
        let mut world = Self {
            now: 0,
            rng: StdRng::seed_from_u64(seed),
            adversary: Adversary::new(&genesis, faulty_ids, behavior),
            genesis,
            nodes,
            network: Network::GOOD,
            crash_rate: 0.0,
            cut: BTreeSet::new(),
            config: BftConfig::default(),
            queue: BinaryHeap::new(),
            events: HashMap::new(),
            next_event: 0,
            chain: BTreeMap::new(),
            commands: HashSet::new(),
            signed_votes: HashMap::new(),
            signed_proposals: HashMap::new(),
            trace: 0,
            violation: None,
        };
        for i in world.correct() {
            world.boot(i);
        }
        if faulty > 0 {
            world.schedule(1, Event::Attack);
        }
        world
    }

    pub fn is_faulty(&self, i: usize) -> bool {
        self.adversary.nodes.contains(&i)
    }

    pub fn correct(&self) -> Vec<usize> {
        (0..self.nodes.len())
            .filter(|i| !self.is_faulty(*i))
            .collect()
    }

    fn schedule(&mut self, after: u64, event: Event) {
        let id = self.next_event;
        self.next_event += 1;
        self.queue.push(Reverse((self.now + after, id)));
        self.events.insert(id, event);
    }

    fn fail(&mut self, what: String) {
        self.violation.get_or_insert(what);
    }

    fn mix(&mut self, value: u64) {
        self.trace = (self.trace.rotate_left(5) ^ value).wrapping_mul(0x517c_c1b7_2722_0a95);
    }

    /// Starts a node from its store.
    pub fn boot(&mut self, i: usize) {
        if self.nodes[i].engine.is_some() {
            return;
        }
        let recovered = match block_on(recover(&self.nodes[i].store, &self.genesis)) {
            Ok(recovered) => recovered,
            Err(err) => return self.fail(format!("node {i} could not restart: {err}")),
        };
        let mut engine = Engine::new(
            self.nodes[i].key.clone(),
            self.config.clone(),
            Arc::new(AcceptAll),
            recovered,
        );
        let mut effects = engine.start();
        for peer in (0..self.nodes.len()).filter(|p| *p != i) {
            effects.extend(engine.step(Input::PeerConnected(node_id(peer))));
        }
        self.nodes[i].life += 1;
        self.nodes[i].engine = Some(engine);
        self.apply(i, effects);
    }

    pub fn crash(&mut self, i: usize) {
        self.nodes[i].engine = None;
        self.nodes[i].life += 1;
        self.mix(1000 + i as u64);
        if self.nodes[i].forgetful {
            // Keeps the decided chain but forgets the votes since then.
            let store = &self.nodes[i].store;
            let tip = block_on(recover(store, &self.genesis)).unwrap();
            let engine = Engine::new(
                self.nodes[i].key.clone(),
                self.config.clone(),
                Arc::new(AcceptAll),
                tip,
            );
            let tip = engine.tip();
            let blank = storage::PersistRecord {
                safety: SafetyRecord::new(tip.cluster, tip.validators.epoch, tip.height + 1),
                decided: None,
            };
            store.apply(blank.writes().unwrap());
        }
    }

    pub fn restart_after(&mut self, i: usize, after: u64) {
        self.schedule(after, Event::Restart(i));
    }

    fn maybe_crash(&mut self, i: usize) -> bool {
        if self.crash_rate > 0.0 && self.rng.gen_bool(self.crash_rate) {
            self.crash(i);
            let after = self.rng.gen_range(1..5000);
            self.restart_after(i, after);
            return true;
        }
        false
    }

    fn apply(&mut self, i: usize, effects: Vec<Effect>) {
        for effect in effects {
            // Crash points: before the write, between a write and what
            // depends on it, and between any two sends.
            if self.maybe_crash(i) {
                return;
            }
            match effect {
                Effect::Persist(record) => {
                    self.nodes[i].store.apply(record.writes().unwrap());
                }
                Effect::Send { to, message } => self.transmit(i, index(&to), message),
                Effect::Broadcast(message) => {
                    for to in (0..self.nodes.len()).filter(|to| *to != i) {
                        self.transmit(i, to, message.clone());
                    }
                }
                Effect::ServeBlocks { to, from_height } => {
                    for height in from_height..from_height + 16 {
                        match block_on(load_block(&self.nodes[i].store, height)).unwrap() {
                            Some(stored) => {
                                let message = Message::Committed(stored.committed);
                                self.transmit(i, index(&to), message);
                            }
                            None => break,
                        }
                    }
                }
                Effect::SetTimer { id, after_ms } => {
                    let life = self.nodes[i].life;
                    self.schedule(after_ms, Event::Timer { node: i, life, id });
                }
                Effect::Decided { height } => self.check_decision(i, height),
                Effect::Misbehavior(evidence) => {
                    if !evidence.verify(&self.genesis.cluster()) {
                        self.fail(format!("node {i} reported evidence that does not verify"));
                    }
                    let culprit = evidence.culprit();
                    if !self.adversary.owns(&culprit) {
                        self.fail(format!("evidence against correct validator {culprit}"));
                    }
                    self.nodes[i].evidence.push(evidence);
                }
                Effect::Halted(reason) => {
                    self.nodes[i].halted = Some(reason);
                }
            }
        }
    }

    fn check_decision(&mut self, i: usize, height: u64) {
        let stored = block_on(load_block(&self.nodes[i].store, height))
            .unwrap()
            .expect("a decision must be durable before it is announced");
        let id = stored.committed.block.id(&self.genesis.cluster());
        self.mix(height ^ u64::from_le_bytes(id.0[..8].try_into().unwrap()));
        if !stored
            .committed
            .precommits
            .iter()
            .all(|vote| vote.block == Some(id) && vote.verify(&self.genesis.cluster()))
        {
            self.fail(format!(
                "node {i} stored a certificate others cannot verify"
            ));
        }
        let node = &mut self.nodes[i];
        // A crash between the write and the announcement skips a height here;
        // catch up from the store.
        while (node.decided.len() as u64) < height - 1 {
            let missing = node.decided.len() as u64 + 1;
            let stored = block_on(load_block(&node.store, missing)).unwrap().unwrap();
            node.decided
                .push(stored.committed.block.id(&self.genesis.cluster()));
        }
        if node.decided.len() as u64 >= height {
            return self.fail(format!("node {i} announced height {height} twice"));
        }
        node.decided.push(id);
        match self.chain.get(&height) {
            Some(first) if *first != id => {
                self.fail(format!("nodes disagree at height {height}"));
            }
            Some(_) => {}
            None => {
                self.chain.insert(height, id);
                for command in stored.committed.block.commands() {
                    if !self.commands.insert(command.id()) {
                        self.fail(format!("command decided twice, at height {height}"));
                    }
                }
            }
        }
    }

    /// Records what correct validators sign and compares it with the past.
    fn audit(&mut self, message: &Message) {
        let mut votes: Vec<Vote> = Vec::new();
        match message {
            Message::Votes(v) | Message::Quorum(v) => votes.extend(v),
            Message::ValidBlock { prevotes, .. } => votes.extend(prevotes),
            Message::Committed(c) => votes.extend(&c.precommits),
            Message::Proposal(p) if !self.adversary.owns(&p.header.proposer) => {
                let h = &p.header;
                let new = (h.block, h.valid_round);
                let old = self
                    .signed_proposals
                    .insert((h.proposer, h.height, h.round), new);
                if old.is_some_and(|old| old != new) {
                    self.fail(format!("a correct node proposed twice: {h:?}"));
                }
            }
            _ => {}
        }
        for vote in votes {
            if self.adversary.owns(&vote.voter) {
                continue;
            }
            let slot = (vote.voter, vote.height, vote.round, vote.kind);
            let old = self.signed_votes.insert(slot, vote.block);
            if old.is_some_and(|old| old != vote.block) {
                self.fail(format!("a correct node voted twice: {vote:?}"));
            }
        }
    }

    fn transmit(&mut self, from: usize, to: usize, message: Message) {
        // The adversary also sends forgeries; correct nodes only pass on what
        // they verified, so their traffic holds every real signature.
        if !self.is_faulty(from) {
            self.audit(&message);
        }
        if self.cut.contains(&(from, to)) || self.rng.gen_bool(self.network.drop) {
            return;
        }
        let copies = 1 + usize::from(self.rng.gen_bool(self.network.duplicate));
        for _ in 0..copies {
            let delay = self
                .rng
                .gen_range(self.network.min_delay..=self.network.max_delay);
            let message = message.clone();
            self.schedule(delay, Event::Deliver { from, to, message });
        }
    }

    /// Lets the adversary send a message, subject to the same network.
    pub fn attack(&mut self, from: usize, to: usize, message: Message) {
        self.transmit(from, to, message);
    }

    pub fn submit(&mut self, i: usize, data: &[u8]) -> CommandId {
        let mut nonce = [0; 16];
        self.rng.fill(&mut nonce);
        self.submit_command(
            i,
            Command {
                nonce,
                data: data.to_vec(),
            },
        )
    }

    pub fn submit_command(&mut self, i: usize, command: Command) -> CommandId {
        let id = command.id();
        if let Some(engine) = &mut self.nodes[i].engine {
            let (_, effects) = engine.submit(command).unwrap();
            self.apply(i, effects);
        }
        id
    }

    pub fn submit_reconfigure(&mut self, i: usize, change: Reconfigure) {
        let effects = self.nodes[i]
            .engine
            .as_mut()
            .unwrap()
            .submit_reconfigure(change)
            .unwrap();
        self.apply(i, effects);
    }

    /// Cuts every link between the groups, in both directions.
    pub fn partition(&mut self, groups: &[&[usize]]) {
        self.cut.clear();
        for (g, a) in groups.iter().enumerate() {
            for (h, b) in groups.iter().enumerate() {
                if g != h {
                    self.cut
                        .extend(a.iter().flat_map(|a| b.iter().map(move |b| (*a, *b))));
                }
            }
        }
    }

    pub fn cut_link(&mut self, a: usize, b: usize) {
        self.cut.extend([(a, b), (b, a)]);
    }

    /// Runs one event. Returns `false` if nothing is left to do.
    fn tick(&mut self) -> bool {
        let Some(Reverse((time, id))) = self.queue.pop() else {
            return false;
        };
        self.now = time;
        let event = self.events.remove(&id).unwrap();
        match event {
            Event::Deliver { from, to, message } => {
                if self.is_faulty(to) {
                    self.adversary.observe(&message);
                    return true;
                }
                // Every message crosses the real wire format.
                let cluster = self.genesis.cluster();
                let bytes = message.encode(&cluster).expect("message fits the wire");
                let message = Message::decode(&cluster, &bytes).expect("message decodes");
                self.mix(self.now ^ (to as u64) << 32 ^ bytes.len() as u64);
                if let Some(engine) = &mut self.nodes[to].engine {
                    let from = node_id(from);
                    let effects = engine.step(Input::Received { from, message });
                    self.apply(to, effects);
                }
            }
            Event::Timer { node, life, id } => {
                if self.nodes[node].life == life {
                    if let Some(engine) = &mut self.nodes[node].engine {
                        let effects = engine.step(Input::Timer(id));
                        self.apply(node, effects);
                    }
                }
            }
            Event::Restart(i) => self.boot(i),
            Event::Attack => {
                Adversary::act(self);
                let after = self.rng.gen_range(20..200);
                self.schedule(after, Event::Attack);
            }
        }
        true
    }

    pub fn run_for(&mut self, ms: u64) {
        let end = self.now + ms;
        while self.violation.is_none()
            && self
                .queue
                .peek()
                .is_some_and(|Reverse((time, _))| *time <= end)
        {
            self.tick();
        }
        self.now = end;
        self.check();
    }

    /// Runs until `done` holds and returns the time it took. Panics after
    /// `limit` ms.
    pub fn run_until(&mut self, limit: u64, what: &str, done: impl Fn(&Self) -> bool) -> u64 {
        let start = self.now;
        while !done(self) {
            self.check();
            assert!(
                self.now < start + limit && self.tick(),
                "{what}: not reached within {limit} ms\n{}",
                self.describe()
            );
        }
        self.check();
        self.now - start
    }

    pub fn check(&self) {
        if let Some(violation) = &self.violation {
            panic!("{violation}\n{}", self.describe());
        }
    }

    /// Ends all faults: the network turns timely and every node is up.
    pub fn heal(&mut self) {
        self.network = Network::GOOD;
        self.crash_rate = 0.0;
        self.cut.clear();
        for i in self.correct() {
            self.boot(i);
        }
    }

    pub fn has_decided(&self, i: usize, ids: &[CommandId]) -> bool {
        self.nodes[i].decided.len() == self.chain.len()
            && ids.iter().all(|id| self.commands.contains(id))
    }

    pub fn everyone_decided(&self, ids: &[CommandId]) -> bool {
        self.correct().iter().all(|i| self.has_decided(*i, ids))
    }

    pub fn describe(&self) -> String {
        let mut text = format!("t={} chain={}\n", self.now, self.chain.len());
        for (i, node) in self.nodes.iter().enumerate() {
            let state = node.engine.as_ref().map(|e| {
                let p = e.progress();
                (p.height, p.round, p.step, p.halted)
            });
            text += &format!("  n{i} faulty={} {state:?}\n", self.is_faulty(i));
        }
        text
    }
}
