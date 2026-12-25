//! Simulated run: virtual time, seeded network delays, one modelled CPU and
//! uplink per node. The engines, encoding and signatures are real, so message,
//! byte and signature counts and the CPU time are measured, while latency and
//! throughput depend on the network and cost parameters.

use crate::alloc::heap_bytes_of;
use crate::client::{decode, encode, Client, Load, EVIL};
use crate::engine::{crypto_ops, Act, Conduct, Engine, Factory, Kind, Rng, Setup, TIMER_SLOTS};
use crate::stats::{ms, peak_rss_kib, percentile, thread_cpu_ns, Row};
use std::cmp::Reverse;
use std::collections::{BTreeMap, BinaryHeap, HashSet, VecDeque};
use std::sync::Arc;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Fault {
    None,
    /// The current leader stops at `fault_ms`.
    CrashLeader,
    /// `faulty` nodes stop at `fault_ms`.
    Crash,
    /// One non-leader is unreachable from `fault_ms` to `heal_ms`.
    Isolate,
    /// The leader stops at `fault_ms` and restarts from its durable state at
    /// `heal_ms`.
    Restart,
    /// Every node does so, like in a power cut.
    RestartAll,
    /// Two halves cannot reach each other from `fault_ms` to `heal_ms`.
    Partition,
    /// Each faulty node runs two copies of itself with the same key. One copy
    /// talks to one half of the correct nodes, the other copy to the rest.
    Equivocate,
    /// Like `Equivocate`, and the two halves cannot reach each other.
    Fork,
    /// Faulty nodes sign with invalid signatures.
    BadSignature,
    /// Faulty nodes send every message `slow_ms` late.
    Slow,
    /// One node sends every other node a different forged commit (Raft).
    Forge,
}

impl Fault {
    pub const ALL: [(&'static str, Fault); 12] = [
        ("none", Fault::None),
        ("crash-leader", Fault::CrashLeader),
        ("crash", Fault::Crash),
        ("isolate", Fault::Isolate),
        ("partition", Fault::Partition),
        ("restart", Fault::Restart),
        ("restart-all", Fault::RestartAll),
        ("equivocate", Fault::Equivocate),
        ("fork", Fault::Fork),
        ("bad-signature", Fault::BadSignature),
        ("slow", Fault::Slow),
        ("forge", Fault::Forge),
    ];

    pub fn parse(name: &str) -> Option<Self> {
        Self::ALL.iter().find(|(n, _)| *n == name).map(|(_, f)| *f)
    }

    fn name(self) -> &'static str {
        Self::ALL.iter().find(|(_, f)| *f == self).unwrap().0
    }

    fn has_twins(self) -> bool {
        matches!(self, Fault::Equivocate | Fault::Fork)
    }

    fn is_byzantine(self) -> bool {
        self.has_twins() || matches!(self, Fault::BadSignature | Fault::Slow | Fault::Forge)
    }
}

/// Virtual CPU time charged per operation, in nanoseconds. `calibrate`
/// measures these on the machine at hand; fixed values keep runs repeatable.
#[derive(Clone, Copy, Debug)]
pub struct Costs {
    pub message_ns: u64,
    pub byte_ns: u64,
    pub sign_ns: u64,
    pub verify_ns: u64,
    /// Per write of a safety record. Only the `bft` engine reports these.
    pub persist_ns: u64,
}

impl Default for Costs {
    fn default() -> Self {
        Self {
            message_ns: 2_000,
            byte_ns: 1,
            sign_ns: 12_000,
            verify_ns: 25_000,
            persist_ns: 0,
        }
    }
}

#[derive(Clone, Debug)]
pub struct Config {
    pub kind: Kind,
    pub n: usize,
    /// Nodes that vote. The others only follow, connected to the voters.
    pub voters: usize,
    pub seed: u64,
    pub load: Load,
    pub batch: usize,
    pub payload: usize,
    pub delay_ms: u64,
    pub jitter_ms: u64,
    /// Zero means unlimited.
    pub uplink_mbps: u64,
    pub warmup_ms: u64,
    pub duration_ms: u64,
    pub timeout_ms: Option<u64>,
    pub retry_ms: u64,
    pub fault: Fault,
    pub faulty: usize,
    /// Spread the faulty nodes over the rotation instead of placing them
    /// next to each other.
    pub spread: bool,
    pub fault_ms: u64,
    pub heal_ms: u64,
    pub slow_ms: u64,
    pub costs: Costs,
    /// See [`crate::crypto::memoize`]. Leaves the CPU columns empty.
    pub memo: bool,
}

impl Config {
    pub fn new(kind: Kind, n: usize) -> Self {
        Self {
            kind,
            n,
            voters: n,
            seed: 1,
            load: Load::Closed(256),
            batch: 64,
            payload: 128,
            delay_ms: 25,
            jitter_ms: 10,
            uplink_mbps: 100,
            warmup_ms: 2_000,
            duration_ms: 10_000,
            timeout_ms: None,
            retry_ms: 30_000,
            fault: Fault::None,
            faulty: kind.max_faults(n),
            spread: false,
            fault_ms: 5_000,
            heal_ms: 10_000,
            slow_ms: 300,
            costs: Costs {
                verify_ns: kind.verify_ns(),
                ..Costs::default()
            },
            memo: false,
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Twin {
    Only,
    A,
    B,
}

struct Instance {
    node: usize,
    copy: Twin,
    engine: Box<dyn Engine>,
    alive: bool,
    correct: bool,
    busy_until: u64,
    uplink_free: u64,
    timers: [u64; TIMER_SLOTS],
    applied: u64,
    seen: HashSet<u64>,
    last_commit: u64,
    max_gap: u64,
    recovered: Option<u64>,
    bytes_out: u64,
    late_commits: u64,
}

enum What {
    Message {
        to: usize,
        from: usize,
        bytes: Arc<[u8]>,
    },
    Timer {
        at: usize,
        slot: usize,
        epoch: u64,
    },
    Tick,
    Fault,
    Heal,
}

const TICK_US: u64 = 20_000;

struct Sim<'a> {
    config: &'a Config,
    now: u64,
    end: u64,
    queue: BinaryHeap<Reverse<(u64, u64, usize)>>,
    events: Vec<Option<What>>,
    free: Vec<usize>,
    order: u64,
    rng: Rng,
    instances: Vec<Instance>,
    /// Instances of each node: one, or two for a node running twins.
    of_node: Vec<Vec<usize>>,
    half: Vec<u8>,
    /// While set, only nodes in the same group reach each other.
    groups: Option<Vec<u8>>,
    last_arrival: Vec<u64>,
    client: Client,
    evil: u64,
    /// The first committed command id seen for each sequence number.
    canonical: Vec<u64>,
    violations: u64,
    recover_from: Option<u64>,
    /// Isolated node and the sequence it has to reach.
    rejoin: Option<(usize, u64)>,
    sent: BTreeMap<&'static str, (u64, u64)>,
    /// `Act::Count` of the correct nodes, warm-up included.
    counts: BTreeMap<&'static str, u64>,
    /// Records stored by the correct nodes, and their bytes.
    persisted: (u64, u64),
    signed: u64,
    verified: u64,
    cpu_ns: u64,
    latencies: Vec<u64>,
}

fn faulty_nodes(config: &Config) -> Vec<usize> {
    let count = match config.fault {
        Fault::Forge => 1,
        _ => config.faulty.min(config.voters - 1),
    };
    if config.spread {
        (0..count).map(|i| i * config.voters / count).collect()
    } else {
        (0..count).collect()
    }
}

impl<'a> Sim<'a> {
    fn new(config: &'a Config) -> Result<Self, String> {
        let n = config.n;
        let factory = Factory::new(Setup {
            kind: config.kind,
            n,
            voters: config.voters,
            seed: config.seed,
            timeout_ms: config.timeout_ms,
            store: None,
        })?;
        if matches!(config.fault, Fault::Restart | Fault::RestartAll) {
            factory.build(0, Conduct::Correct).restart()?;
        }
        if config.memo {
            #[cfg(feature = "hotstuff")]
            crate::crypto::memoize();
        }
        let byzantine: HashSet<usize> = if config.fault.is_byzantine() {
            faulty_nodes(config).into_iter().collect()
        } else {
            HashSet::new()
        };
        let mut instances = Vec::new();
        let mut of_node = vec![Vec::new(); n];
        for (node, slots) in of_node.iter_mut().enumerate() {
            let faulty = byzantine.contains(&node);
            let copies: &[Twin] = if faulty && config.fault.has_twins() {
                &[Twin::A, Twin::B]
            } else {
                &[Twin::Only]
            };
            let conduct = match config.fault {
                Fault::BadSignature if faulty => Conduct::BadSignature,
                _ if copies.len() == 2 => Conduct::Twin,
                _ => Conduct::Correct,
            };
            for &copy in copies {
                let conduct = match copy {
                    Twin::B => Conduct::SecondTwin,
                    _ => conduct,
                };
                slots.push(instances.len());
                instances.push(Instance {
                    node,
                    copy,
                    engine: factory.build(node, conduct),
                    alive: true,
                    correct: !faulty,
                    busy_until: 0,
                    uplink_free: 0,
                    timers: [0; TIMER_SLOTS],
                    applied: 0,
                    seen: HashSet::new(),
                    last_commit: 0,
                    max_gap: 0,
                    recovered: None,
                    bytes_out: 0,
                    late_commits: 0,
                });
            }
        }
        // Alternate over the correct nodes, so that both halves are equal.
        let mut half = vec![0; n];
        for (i, node) in (0..n).filter(|i| !byzantine.contains(i)).enumerate() {
            let correct = n - byzantine.len();
            half[node] = u8::from(i >= correct.div_ceil(2));
        }
        let last_arrival = vec![0; instances.len() * instances.len()];
        Ok(Self {
            now: 0,
            end: (config.warmup_ms + config.duration_ms) * 1000,
            queue: BinaryHeap::new(),
            events: Vec::new(),
            free: Vec::new(),
            order: 0,
            rng: Rng(config.seed),
            instances,
            of_node,
            half,
            groups: None,
            last_arrival,
            client: Client::new(config.load, config.payload, config.retry_ms * 1000),
            evil: 0,
            canonical: Vec::new(),
            violations: 0,
            recover_from: None,
            rejoin: None,
            sent: BTreeMap::new(),
            counts: BTreeMap::new(),
            persisted: (0, 0),
            signed: 0,
            verified: 0,
            cpu_ns: 0,
            latencies: Vec::new(),
            config,
        })
    }

    fn schedule(&mut self, at: u64, what: What) {
        let slot = self.free.pop().unwrap_or_else(|| {
            self.events.push(None);
            self.events.len() - 1
        });
        self.events[slot] = Some(what);
        self.order += 1;
        self.queue.push(Reverse((at, self.order, slot)));
    }

    fn measuring(&self) -> bool {
        self.now >= self.config.warmup_ms * 1000
    }

    fn reachable(&self, from: usize, to: usize) -> bool {
        let (a, b) = (&self.instances[from], &self.instances[to]);
        if let Some(groups) = &self.groups {
            if groups[a.node] != groups[b.node] {
                return false;
            }
        }
        let fork = self.config.fault == Fault::Fork;
        match (a.copy, b.copy) {
            (Twin::Only, Twin::Only) => !fork || self.half[a.node] == self.half[b.node],
            (Twin::Only, copy) => !fork || (copy == Twin::B) == (self.half[a.node] == 1),
            (copy, Twin::Only) => (copy == Twin::B) == (self.half[b.node] == 1),
            (x, y) => x == y,
        }
    }

    fn send(&mut self, from: usize, to_node: usize, bytes: &Arc<[u8]>, kind: &'static str) {
        let size = bytes.len() as u64;
        let measuring = self.measuring();
        let sender = &mut self.instances[from];
        if sender.correct && measuring {
            let total = self.sent.entry(kind).or_default();
            total.0 += 1;
            total.1 += size;
            sender.bytes_out += size;
        }
        let ready = sender.busy_until.max(sender.uplink_free);
        // Mbit/s equals bit/us.
        let sending = (size * 8).checked_div(self.config.uplink_mbps).unwrap_or(0);
        sender.uplink_free = ready + sending;
        let mut leaves = ready + sending;
        if !sender.correct && self.config.fault == Fault::Slow {
            leaves += self.config.slow_ms * 1000;
        }
        let from_node = sender.node;
        for i in 0..self.of_node[to_node].len() {
            let to = self.of_node[to_node][i];
            if !self.reachable(from, to) {
                continue;
            }
            let delay = self.config.delay_ms * 1000 + self.rng.up_to(self.config.jitter_ms * 1000);
            // Links deliver in order, like the reliable ordered transport.
            let link = from * self.instances.len() + to;
            let at = (leaves + delay).max(self.last_arrival[link]);
            self.last_arrival[link] = at;
            if at <= self.end {
                let bytes = bytes.clone();
                self.schedule(
                    at,
                    What::Message {
                        to,
                        from: from_node,
                        bytes,
                    },
                );
            }
        }
    }

    /// Runs one engine call, charges its cost and carries out the results.
    fn drive(&mut self, at: usize, input: usize, call: impl FnOnce(&mut dyn Engine) -> Vec<Act>) {
        let mut acts = self.charge(at, input, call);
        let mut todo = VecDeque::new();
        loop {
            todo.extend(acts);
            while let Some(act) = todo.pop_front() {
                match act {
                    Act::Send { to, bytes, kind } => self.send(at, to, &bytes, kind),
                    Act::Broadcast { bytes, kind } => {
                        let me = self.instances[at].node;
                        let voters = self.config.voters;
                        for step in 1..self.config.n {
                            let to = (me + step) % self.config.n;
                            if me < voters || to < voters {
                                self.send(at, to, &bytes, kind);
                            }
                        }
                    }
                    Act::SetTimer { slot, after_us } => {
                        let instance = &mut self.instances[at];
                        instance.timers[slot] += 1;
                        let epoch = instance.timers[slot];
                        let due = instance.busy_until + after_us;
                        self.schedule(due, What::Timer { at, slot, epoch });
                    }
                    Act::Commit(entries) => self.commit(at, entries),
                    Act::Persisted { bytes } => {
                        if self.instances[at].correct && self.measuring() {
                            self.persisted.0 += 1;
                            self.persisted.1 += bytes as u64;
                        }
                    }
                    Act::Count(what) => {
                        if self.instances[at].correct || what == "evil_proposals" {
                            *self.counts.entry(what).or_default() += 1;
                        }
                    }
                    Act::WantCommands => {
                        let commands = self.commands_for(at);
                        let more = self.charge(at, 0, |e| e.propose(commands));
                        // Results of the nested call come first, as in the
                        // order in which the engine produced them.
                        for act in more.into_iter().rev() {
                            todo.push_front(act);
                        }
                    }
                }
            }
            if !self.takes_commands(at) {
                return;
            }
            let commands = self.client.take(self.now, self.config.batch);
            if commands.is_empty() {
                return;
            }
            acts = self.charge(at, 0, |e| e.propose(commands));
        }
    }

    fn takes_commands(&self, at: usize) -> bool {
        let instance = &self.instances[at];
        // Raft has one entry point, faulty or not. Where any node will do,
        // clients use a correct one.
        instance.alive
            && instance.engine.accepts_now()
            && (instance.correct || self.config.kind == Kind::Raft)
    }

    fn commands_for(&mut self, at: usize) -> Vec<Vec<u8>> {
        if self.instances[at].copy == Twin::B {
            self.evil += 1;
            return vec![encode(EVIL | self.evil, self.config.payload)];
        }
        self.client.take(self.now, self.config.batch)
    }

    fn charge(
        &mut self,
        at: usize,
        input: usize,
        call: impl FnOnce(&mut dyn Engine) -> Vec<Act>,
    ) -> Vec<Act> {
        let measuring = self.measuring();
        let instance = &mut self.instances[at];
        let (signed, verified) = crypto_ops();
        let cpu = thread_cpu_ns();
        let acts = call(instance.engine.as_mut());
        let cpu = thread_cpu_ns() - cpu;
        let ops = crypto_ops();
        let (signed, verified) = (ops.0 - signed, ops.1 - verified);
        let encoded: usize = acts
            .iter()
            .map(|act| match act {
                Act::Send { bytes, .. } | Act::Broadcast { bytes, .. } => bytes.len(),
                _ => 0,
            })
            .sum();
        let persisted = acts
            .iter()
            .filter(|act| matches!(act, Act::Persisted { .. }))
            .count() as u64;
        let costs = &self.config.costs;
        let cost_ns = costs.message_ns
            + (input + encoded) as u64 * costs.byte_ns
            + signed * costs.sign_ns
            + verified * costs.verify_ns
            + persisted * costs.persist_ns;
        instance.busy_until = instance.busy_until.max(self.now) + cost_ns / 1000;
        if measuring && instance.correct {
            self.signed += signed;
            self.verified += verified;
            self.cpu_ns += cpu;
        }
        acts
    }

    fn commit(&mut self, at: usize, entries: Vec<(u64, Vec<u8>)>) {
        let measuring = self.measuring();
        let instance = &mut self.instances[at];
        if !instance.correct {
            return;
        }
        let when = instance.busy_until;
        for (sequence, command) in entries {
            let id = decode(&command);
            let expected = instance.applied + 1;
            instance.applied = sequence;
            match self.canonical.get(sequence as usize - 1) {
                Some(&known) if known != id => self.violations += 1,
                Some(_) => {}
                None => self.canonical.push(id),
            }
            if sequence != expected {
                self.violations += 1;
            }
            if id & EVIL != 0 || !instance.seen.insert(id) {
                continue;
            }
            self.client.committed(id, when);
            let created = self.client.created_at(id);
            if measuring {
                self.latencies.push(when.saturating_sub(created));
            }
            if when + 5_000_000 >= self.end {
                instance.late_commits += 1;
            }
            if instance.recovered.is_none()
                && self.rejoin.is_none()
                && self.recover_from.is_some_and(|t| created >= t)
            {
                instance.recovered = Some(when);
            }
        }
        if measuring {
            let since = instance.last_commit.max(self.config.warmup_ms * 1000);
            instance.max_gap = instance.max_gap.max(when.saturating_sub(since));
        }
        instance.last_commit = when;
        if let Some((node, target)) = self.rejoin {
            if node == instance.node && instance.applied >= target && instance.recovered.is_none() {
                instance.recovered = Some(when);
            }
        }
    }

    fn inject(&mut self) {
        let config = self.config;
        let leader = self
            .instances
            .iter()
            .position(|i| i.engine.is_leader())
            .unwrap_or(0);
        match config.fault {
            Fault::CrashLeader => {
                self.instances[leader].alive = false;
                self.instances[leader].correct = false;
                self.recover_from = Some(self.now);
            }
            Fault::Crash => {
                for node in faulty_nodes(config) {
                    self.instances[node].alive = false;
                    self.instances[node].correct = false;
                }
                self.recover_from = Some(self.now);
            }
            Fault::Restart => self.instances[leader].alive = false,
            Fault::RestartAll => self.instances.iter_mut().for_each(|i| i.alive = false),
            Fault::Isolate => {
                let node = (leader + config.voters / 2) % config.voters;
                let mut groups = vec![0; config.n];
                groups[node] = 1;
                self.groups = Some(groups);
            }
            Fault::Partition => {
                self.groups = Some((0..config.n).map(|i| (i % 2) as u8).collect());
            }
            Fault::Forge => {
                let forger = faulty_nodes(config)[0];
                for to in 0..config.n {
                    self.evil += 1;
                    let command = encode(EVIL | self.evil, config.payload);
                    let forged = self.instances[forger].engine.forge(command);
                    if let (Some(bytes), true) = (forged, to != forger) {
                        self.send(forger, to, &bytes.into(), "forged");
                    }
                }
            }
            _ => {}
        }
    }

    fn heal(&mut self) {
        if let Some(groups) = self.groups.take() {
            self.recover_from = Some(self.now);
            if self.config.fault == Fault::Isolate {
                let node = groups.iter().position(|&g| g == 1).unwrap();
                self.rejoin = Some((node, self.canonical.len() as u64));
            }
        }
        let down: Vec<_> = (0..self.instances.len())
            .filter(|&at| !self.instances[at].alive)
            .collect();
        if !matches!(self.config.fault, Fault::Restart | Fault::RestartAll) || down.is_empty() {
            return;
        }
        self.recover_from = Some(self.now);
        if self.config.fault == Fault::Restart {
            let node = self.instances[down[0]].node;
            self.rejoin = Some((node, self.canonical.len() as u64));
        }
        for &at in &down {
            let instance = &mut self.instances[at];
            instance.applied = instance.engine.restart().expect("checked at the start");
            instance.alive = true;
            for epoch in &mut instance.timers {
                *epoch += 1;
            }
        }
        for at in down {
            self.drive(at, 0, |e| e.start());
        }
    }

    fn run(mut self) -> Row {
        self.client.tick(0);
        self.schedule(TICK_US, What::Tick);
        if self.config.fault != Fault::None {
            self.schedule(self.config.fault_ms * 1000, What::Fault);
            self.schedule(self.config.heal_ms * 1000, What::Heal);
        }
        for at in 0..self.instances.len() {
            self.drive(at, 0, |e| e.start());
        }
        while let Some(Reverse((time, _, slot))) = self.queue.pop() {
            if time > self.end {
                break;
            }
            self.now = time;
            self.free.push(slot);
            match self.events[slot].take().expect("scheduled event") {
                What::Message { to, from, bytes } => {
                    if self.instances[to].alive {
                        self.drive(to, bytes.len(), |e| e.on_message(from, &bytes));
                    }
                }
                What::Timer { at, slot, epoch } => {
                    let instance = &self.instances[at];
                    if instance.alive && instance.timers[slot] == epoch {
                        self.drive(at, 0, |e| e.on_timer(slot));
                    }
                }
                What::Tick => {
                    self.client.tick(self.now);
                    // An engine that accepts commands at any time gets the new
                    // ones right away, a different node each time.
                    let count = self.instances.len();
                    let first = (self.now / TICK_US) as usize;
                    for at in (0..count).map(|i| (first + i) % count) {
                        if self.client.waiting() > 0 && self.takes_commands(at) {
                            self.drive(at, 0, |_| Vec::new());
                        }
                    }
                    self.schedule(self.now + TICK_US, What::Tick);
                }
                What::Fault => self.inject(),
                What::Heal => self.heal(),
            }
        }
        self.now = self.end;
        self.report()
    }

    fn report(mut self) -> Row {
        let config = self.config;
        let seconds = config.duration_ms as f64 / 1000.0;
        self.latencies.sort_unstable();
        let correct: Vec<usize> = (0..self.instances.len())
            .filter(|&i| self.instances[i].correct)
            .collect();
        let count = correct.len() as f64;
        let commands = self.latencies.len() as f64 / count;
        let per_command = |v: f64| {
            if commands > 0.0 {
                format!("{:.2}", v / commands)
            } else {
                String::new()
            }
        };
        let of = |f: &dyn Fn(&Instance) -> u64| -> Vec<u64> {
            correct.iter().map(|&i| f(&self.instances[i])).collect()
        };
        let messages: u64 = self.sent.values().map(|v| v.0).sum();
        let bytes: u64 = self.sent.values().map(|v| v.1).sum();
        let kinds: Vec<_> = self
            .sent
            .iter()
            .map(|(kind, (count, bytes))| format!("{kind}:{count}:{bytes}"))
            .collect();
        let waiting = |i: &Instance| {
            let since = i.last_commit.max(config.warmup_ms * 1000);
            i.max_gap.max(self.end.saturating_sub(since))
        };
        let max_gap = of(&waiting).into_iter().max();
        let recovery = match (self.recover_from, self.rejoin) {
            (Some(from), Some((node, _))) => self.instances[self.of_node[node][0]]
                .recovered
                .map(|t| t - from),
            (Some(from), None) => correct
                .iter()
                .map(|&i| self.instances[i].recovered.map(|t| t - from))
                .collect::<Option<Vec<_>>>()
                .and_then(|v| v.into_iter().max()),
            _ => None,
        };
        let progressing = of(&|i| i.late_commits)
            .into_iter()
            .filter(|&c| c > 0)
            .count();
        let max_out = of(&|i| i.bytes_out).into_iter().max().unwrap_or(0);
        let violations = self.violations;

        let mut row = Row::default();
        row.push("mode", "sim");
        row.push("engine", config.kind.name());
        row.push("n", config.n);
        row.push("voters", config.voters);
        row.push("seed", config.seed);
        row.push("load", format!("{:?}", config.load));
        row.push("batch", config.batch);
        row.push("payload", config.payload);
        row.push(
            "delay_ms",
            format!("{}+{}", config.delay_ms, config.jitter_ms),
        );
        row.push("uplink_mbps", config.uplink_mbps);
        let timeout = config.timeout_ms.map(|t| t.to_string());
        row.push("timeout_ms", timeout.unwrap_or_else(|| "default".into()));
        row.push("duration_ms", config.duration_ms);
        row.push("fault", config.fault.name());
        let faulty = match config.fault {
            Fault::None | Fault::Partition => 0,
            Fault::CrashLeader | Fault::Isolate | Fault::Forge | Fault::Restart => 1,
            Fault::RestartAll => config.n,
            _ => config.faulty,
        };
        row.push("faulty", faulty);
        row.push(
            "placement",
            if config.spread { "spread" } else { "adjacent" },
        );
        row.push("commands", format!("{commands:.0}"));
        row.push("throughput_cps", format!("{:.1}", commands / seconds));
        row.push("p50_ms", ms(percentile(&self.latencies, 50.0)));
        row.push("p95_ms", ms(percentile(&self.latencies, 95.0)));
        row.push("p99_ms", ms(percentile(&self.latencies, 99.0)));
        row.push("msgs_per_cmd", per_command(messages as f64));
        row.push("bytes_per_cmd", per_command(bytes as f64));
        row.push("messages", messages);
        row.push("bytes", bytes);
        let max_mbps = max_out as f64 * 8.0 / 1e6 / seconds;
        row.push("max_node_out_mbps", format!("{max_mbps:.3}"));
        row.push("signed", self.signed);
        row.push("verified", self.verified);
        row.push("verify_per_cmd", per_command(self.verified as f64));
        let cpu = |text: String| if config.memo { String::new() } else { text };
        row.push(
            "cpu_us_per_cmd",
            cpu(per_command(self.cpu_ns as f64 / 1000.0)),
        );
        let share = self.cpu_ns as f64 / 1e9 / seconds / count * 100.0;
        row.push("cpu_pct_per_node", cpu(format!("{share:.3}")));
        row.push("persists", self.persisted.0);
        row.push("persisted_bytes", self.persisted.1);
        for what in ["evidence", "halted", "refused", "evil_proposals"] {
            row.push(what, self.counts.get(what).unwrap_or(&0));
        }
        row.push("recovery_ms", ms(recovery));
        row.push("max_gap_ms", ms(max_gap));
        row.push("violations", violations);
        let evil = self.canonical.iter().filter(|&id| id & EVIL != 0).count();
        row.push("evil_commands", evil);
        row.push(
            "progressing_nodes",
            format!("{progressing}/{}", correct.len()),
        );
        row.push("kinds", kinds.join(";"));

        // Freeing the engines tells what they held at the end.
        let mut heap = 0;
        for (i, instance) in std::mem::take(&mut self.instances).into_iter().enumerate() {
            if correct.contains(&i) {
                heap += heap_bytes_of(instance.engine);
            }
        }
        row.push("heap_bytes_per_node", format!("{:.0}", heap as f64 / count));
        row.push("log_commands", self.canonical.len());
        row.push("peak_rss_kib", peak_rss_kib());
        row
    }
}

pub fn run(config: &Config) -> Result<Row, String> {
    Ok(Sim::new(config)?.run())
}
