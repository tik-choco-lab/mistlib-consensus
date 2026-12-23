#![cfg(feature = "hotstuff")]

use ed25519_dalek::SigningKey;
use mistlib_consensus_bench::bft_proto::*;
use mistlib_consensus_core::{
    hotstuff::{CryptoProvider, Ed25519Crypto, NoopCrypto},
    NodeId,
};
use std::{
    collections::BTreeMap,
    sync::{
        atomic::{AtomicUsize, Ordering},
        Arc,
    },
};

fn node_id(i: usize) -> NodeId {
    NodeId(format!("node-{i:04}"))
}

fn ids(n: usize) -> Vec<NodeId> {
    (0..n).map(node_id).collect()
}

fn config() -> ProtoConfig {
    ProtoConfig {
        propose_ms: 30,
        propose_step_ms: 15,
        vote_ms: 14,
        vote_step_ms: 7,
        status_ms: 9,
        status_fanout: 2,
    }
}

fn block(height: u64, round: u32, proposer: u32, byte: u8) -> Block {
    Block {
        height,
        round,
        proposer,
        commands: vec![vec![byte]],
    }
}

fn proposal(
    block: Block,
    round: u32,
    valid_round: Option<u32>,
    crypto: &impl CryptoProvider,
) -> ProtoMessage {
    let mut p = Proposal {
        height: block.height,
        round,
        valid_round,
        block,
        signature: vec![],
    };
    p.signature = crypto.sign(&p.digest());
    ProtoMessage::Proposal(p)
}

fn vote(height: u64, round: u32, kind: VoteKind, id: Option<[u8; 32]>, signer: u32) -> Vote {
    Vote {
        height,
        round,
        kind,
        block_id: id,
        signer,
        signature: vec![],
    }
}

fn signed(mut vote: Vote, crypto: &impl CryptoProvider) -> Vote {
    vote.signature = crypto.sign(&vote.digest());
    vote
}

fn deliver<C: CryptoProvider>(node: &mut ProtoState<C>, msg: ProtoMessage) -> Vec<Effect> {
    node.step(Input::Message {
        from: node_id(3),
        msg,
    })
}

fn own_vote(out: &[Effect], kind: VoteKind) -> Option<Option<[u8; 32]>> {
    out.iter().find_map(|effect| match effect {
        Effect::Broadcast {
            msg: ProtoMessage::Vote(v),
        } if v.kind == kind => Some(v.block_id),
        _ => None,
    })
}

type History = Vec<(u32, Vec<Vec<u8>>)>;
struct Sim {
    ids: Vec<NodeId>,
    nodes: Vec<ProtoState<NoopCrypto>>,
    halted: Vec<usize>,
    isolated: Option<usize>,
    loss_until: u64,
    queue: BTreeMap<(u64, u64), (usize, Input)>,
    now: u64,
    serial: u64,
    random: u64,
    history: Vec<History>,
    sync_blocks: usize,
}

impl Sim {
    fn new(n: usize, seed: u64, halted: Vec<usize>) -> Self {
        let ids = ids(n);
        let nodes = ids
            .iter()
            .map(|id| ProtoState::new(id.clone(), ids.clone(), NoopCrypto, config()))
            .collect();
        Self {
            ids,
            nodes,
            halted,
            isolated: None,
            loss_until: 0,
            queue: BTreeMap::new(),
            now: 0,
            serial: 0,
            random: seed,
            history: vec![vec![]; n],
            sync_blocks: 0,
        }
    }

    fn random(&mut self, max: u64) -> u64 {
        self.random = self
            .random
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1);
        (self.random >> 32) % max
    }

    fn schedule(&mut self, to: usize, after: u64, input: Input) {
        self.serial += 1;
        self.queue
            .insert((self.now + after, self.serial), (to, input));
    }

    fn send(&mut self, from: usize, to: usize, msg: ProtoMessage) {
        if self.isolated.is_some_and(|i| i == from || i == to) {
            return;
        }
        let lossy = self.now < self.loss_until;
        if lossy && self.random(100) < 38 {
            return;
        }
        let delay = 1 + self.random(if lossy { 55 } else { 4 });
        self.schedule(
            to,
            delay,
            Input::Message {
                from: self.ids[from].clone(),
                msg,
            },
        );
    }

    fn effects(&mut self, from: usize, effects: Vec<Effect>) {
        for effect in effects {
            match effect {
                Effect::Send { to, msg } => {
                    if matches!(msg, ProtoMessage::Committed(_)) {
                        self.sync_blocks += 1;
                    }
                    self.send(from, self.ids.iter().position(|id| *id == to).unwrap(), msg);
                }
                Effect::Broadcast { msg } => {
                    for to in (0..self.nodes.len()).filter(|&to| to != from) {
                        self.send(from, to, msg.clone());
                    }
                }
                Effect::SetTimer { timer, after_ms } => {
                    self.schedule(from, after_ms, Input::Timer(timer))
                }
                Effect::NeedCommands { height, round } => {
                    let commands = if height % 3 == 0 {
                        vec![]
                    } else {
                        vec![[height.to_be_bytes().as_slice(), &round.to_be_bytes()].concat()]
                    };
                    self.schedule(
                        from,
                        0,
                        Input::Commands {
                            height,
                            round,
                            commands,
                        },
                    );
                }
                Effect::Commit {
                    height,
                    round,
                    commands,
                } => {
                    let i = self.history[from].len();
                    assert_eq!(height, i as u64 + 1);
                    for entry in &self.history {
                        if let Some((_, other)) = entry.get(i) {
                            assert_eq!(&commands, other, "disagreement at height {height}");
                        }
                    }
                    self.history[from].push((round, commands));
                }
            }
        }
    }

    fn start(&mut self) {
        for i in 0..self.nodes.len() {
            if !self.halted.contains(&i) {
                let effects = self.nodes[i].start();
                self.effects(i, effects);
            }
        }
    }

    fn run(&mut self, until: u64) {
        while self
            .queue
            .first_key_value()
            .is_some_and(|(&(at, _), _)| at <= until)
        {
            let ((at, _), (to, input)) = self.queue.pop_first().unwrap();
            self.now = at;
            if !self.halted.contains(&to) {
                let effects = self.nodes[to].step(input);
                self.effects(to, effects);
            }
        }
        self.now = until;
    }

    fn all_committed(&self, count: usize) -> bool {
        self.history
            .iter()
            .enumerate()
            .all(|(i, h)| self.halted.contains(&i) || h.len() >= count)
    }
}

#[test]
fn happy_path() {
    let mut sim = Sim::new(4, 1, vec![]);
    sim.start();
    sim.run(150);
    assert!(sim.all_committed(8));
    assert!(sim.history.iter().all(|h| h[0].0 == 0 && h[2].1.is_empty()));
}

#[test]
fn crashed_proposers() {
    for (n, halted, first_round) in [(4, vec![1], 1), (7, vec![1, 2], 2)] {
        let mut sim = Sim::new(n, 2, halted);
        sim.start();
        sim.run(1200);
        assert!(sim.all_committed(8));
        assert_eq!(sim.history[0][0].0, first_round);
    }
}

#[test]
fn lossy_network_heals() {
    for seed in 0..64 {
        let mut sim = Sim::new(4, seed, vec![]);
        sim.loss_until = 240;
        sim.start();
        sim.run(1400);
        assert!(sim.all_committed(10), "seed {seed}");
    }
}

#[test]
fn partitioned_validator_catches_up() {
    let mut sim = Sim::new(4, 43, vec![]);
    sim.isolated = Some(3);
    sim.start();
    sim.run(1200);
    assert!(sim.history[0].len() > 32);
    assert!(sim.history[3].is_empty());
    sim.isolated = None;
    sim.run(1500);
    assert!(sim.all_committed(40));
    assert!(sim.sync_blocks > 32);
}

#[test]
fn equivocation_does_not_split_commits() {
    for seed in 0..64 {
        let mut sim = Sim::new(4, seed, vec![1]);
        sim.loss_until = 80;
        sim.start();
        let a = block(1, 0, 1, 80);
        let b = block(1, 0, 1, 81);
        for (i, value) in [(0, &a), (2, &a), (3, &b)] {
            let delay = sim.random(10);
            let from = sim.ids[1].clone();
            sim.schedule(
                i,
                delay,
                Input::Message {
                    from: from.clone(),
                    msg: proposal(value.clone(), 0, None, &NoopCrypto),
                },
            );
            for kind in [VoteKind::Prevote, VoteKind::Precommit] {
                for value in [&a, &b] {
                    let delay = sim.random(25);
                    let v = vote(1, 0, kind, Some(value.id()), 1);
                    sim.schedule(
                        i,
                        delay,
                        Input::Message {
                            from: from.clone(),
                            msg: ProtoMessage::Vote(v),
                        },
                    );
                }
            }
        }
        sim.run(900);
        assert!(sim.all_committed(6), "seed {seed}");
    }
}

#[test]
fn locks_require_a_matching_pol_to_prevote_a_different_value() {
    use VoteKind::{Precommit, Prevote};
    let ids = ids(4);
    let mut node = ProtoState::new(ids[0].clone(), ids, NoopCrypto, config());
    node.start();
    let a = block(1, 0, 1, 10);
    let b = block(1, 1, 2, 11);
    deliver(&mut node, proposal(a.clone(), 0, None, &NoopCrypto));
    let mut out = vec![];
    for signer in [1, 2] {
        out = deliver(
            &mut node,
            ProtoMessage::Vote(vote(1, 0, Prevote, Some(a.id()), signer)),
        );
    }
    assert_eq!(own_vote(&out, Precommit), Some(Some(a.id())));
    for signer in [1, 2] {
        deliver(
            &mut node,
            ProtoMessage::Vote(vote(1, 0, Precommit, None, signer)),
        );
    }
    node.step(Input::Timer(Timer::Precommit {
        height: 1,
        round: 0,
    }));
    let out = deliver(&mut node, proposal(b.clone(), 1, None, &NoopCrypto));
    assert_eq!(own_vote(&out, Prevote), Some(None));
    for signer in [1, 2] {
        deliver(
            &mut node,
            ProtoMessage::Vote(vote(1, 2, Prevote, None, signer)),
        );
    }
    assert_eq!(node.round(), 2);
    let out = deliver(&mut node, proposal(b.clone(), 2, Some(1), &NoopCrypto));
    assert_eq!(own_vote(&out, Prevote), None);
    let mut out = deliver(
        &mut node,
        ProtoMessage::VoteBatch(
            (1..=3)
                .map(|i| vote(1, 1, Prevote, Some(b.id()), i))
                .collect(),
        ),
    );
    assert_eq!(own_vote(&out, Prevote), Some(Some(b.id())));

    for signer in [1, 2] {
        out = deliver(
            &mut node,
            ProtoMessage::Vote(vote(1, 3, Prevote, None, signer)),
        );
    }
    assert!(out.iter().any(|e| matches!(e, Effect::Broadcast {
        msg: ProtoMessage::Proposal(p)
    } if p.round == 3 && p.valid_round == Some(0) && p.block == a)));
}

#[test]
fn quorum_batch_overrides_conflicts() {
    use VoteKind::Prevote;
    let ids = ids(4);
    let mut node = ProtoState::new(ids[0].clone(), ids, NoopCrypto, config());
    node.start();
    let a = block(1, 0, 1, 1);
    deliver(&mut node, proposal(a.clone(), 0, None, &NoopCrypto));
    deliver(
        &mut node,
        ProtoMessage::Vote(vote(1, 0, Prevote, Some(a.id()), 2)),
    );
    for id in [None, Some([3; 32]), Some(a.id())] {
        let out = deliver(&mut node, ProtoMessage::Vote(vote(1, 0, Prevote, id, 1)));
        assert_eq!(own_vote(&out, VoteKind::Precommit), None);
    }
    let batch = (0..3)
        .map(|i| vote(1, 0, Prevote, Some(a.id()), i))
        .collect();
    let out = deliver(&mut node, ProtoMessage::VoteBatch(batch));
    assert_eq!(own_vote(&out, VoteKind::Precommit), Some(Some(a.id())));
}

struct CountCrypto(Ed25519Crypto, Arc<AtomicUsize>);

impl CryptoProvider for CountCrypto {
    fn sign(&self, digest: &[u8; 32]) -> Vec<u8> {
        self.0.sign(digest)
    }

    fn verify(&self, from: &NodeId, digest: &[u8; 32], sig: &[u8]) -> bool {
        self.1.fetch_add(1, Ordering::Relaxed);
        self.0.verify(from, digest, sig)
    }
}

#[test]
fn ed25519_rejects_wrong_signers_and_accepts_relays() {
    use VoteKind::{Precommit, Prevote};
    let ids = ids(4);
    let keys = (0..4)
        .map(|i| SigningKey::from_bytes(&[i; 32]))
        .collect::<Vec<_>>();
    let registry: std::collections::HashMap<_, _> = ids
        .iter()
        .cloned()
        .zip(keys.iter().map(SigningKey::verifying_key))
        .collect();
    let crypto: Vec<_> = keys
        .into_iter()
        .map(|key| Ed25519Crypto::new(key, registry.clone()))
        .collect();
    let mut crypto = crypto.into_iter();
    let calls = Arc::new(AtomicUsize::new(0));
    let own = CountCrypto(crypto.next().unwrap(), Arc::clone(&calls));
    let mut node = ProtoState::new(ids[0].clone(), ids, own, config());
    let [one, two, three] = std::array::from_fn(|_| crypto.next().unwrap());
    node.start();

    let a = block(1, 0, 1, 1);
    let id = Some(a.id());
    let bad = deliver(&mut node, proposal(a.clone(), 0, None, &three));
    assert_eq!(own_vote(&bad, Prevote), None);
    let good = deliver(&mut node, proposal(a.clone(), 0, None, &one));
    assert_eq!(own_vote(&good, Prevote), Some(id));
    assert_eq!(calls.load(Ordering::Relaxed), 2); // The local prevote needs no verification.

    let v = vote(1, 0, Prevote, id, 2);
    let one_vote = ProtoMessage::Vote(signed(vote(1, 0, Prevote, id, 1), &one));
    deliver(&mut node, one_vote.clone());
    deliver(&mut node, one_vote);
    assert_eq!(calls.load(Ordering::Relaxed), 3);
    let bad = deliver(&mut node, ProtoMessage::Vote(signed(v.clone(), &three)));
    assert_eq!(own_vote(&bad, Precommit), None);
    let good = deliver(&mut node, ProtoMessage::Vote(signed(v, &two)));
    assert_eq!(own_vote(&good, Precommit), Some(id));

    let precommits = vec![
        signed(vote(1, 0, Precommit, id, 1), &one),
        signed(vote(1, 0, Precommit, id, 2), &two),
        signed(vote(1, 0, Precommit, id, 3), &one),
    ];
    let mut c = Committed {
        block: a,
        round: 0,
        precommits,
        more: false,
    };
    deliver(&mut node, ProtoMessage::Committed(c.clone()));
    assert_eq!(node.height(), 1);
    c.precommits[2] = signed(vote(1, 0, Precommit, id, 3), &three);
    deliver(&mut node, ProtoMessage::Committed(c));
    assert_eq!(node.height(), 2);
}

#[test]
fn next_height_is_replayed_and_a_bounded_reply_can_continue_immediately() {
    let mut node = ProtoState::new(node_id(0), ids(4), NoopCrypto, config());
    node.start();
    let committed = |height, more| {
        let block = block(height, 0, height as u32 % 4, height as u8);
        let precommits = (1..=3)
            .map(|i| vote(height, 0, VoteKind::Precommit, Some(block.id()), i))
            .collect();
        ProtoMessage::Committed(Committed {
            block,
            round: 0,
            precommits,
            more,
        })
    };
    assert!(deliver(&mut node, committed(3, false)).is_empty());
    assert!(deliver(&mut node, committed(2, true)).is_empty());
    let out = deliver(&mut node, committed(1, false));
    assert_eq!(node.height(), 3);
    assert_eq!(
        out.iter()
            .filter(|e| matches!(e, Effect::Commit { .. }))
            .count(),
        2
    );
    assert!(out.iter().any(|e| matches!(e, Effect::Send {
        to, msg: ProtoMessage::Status(s)
    } if *to == node_id(3) && s.height == 3)));
}

#[test]
fn distant_round_requires_distinct_signed_evidence() {
    let mut node = ProtoState::new(node_id(0), ids(4), NoopCrypto, config());
    node.start();
    let r = 49; // Proposer index 2 at height 1.
    for kind in [VoteKind::Prevote, VoteKind::Precommit] {
        deliver(&mut node, ProtoMessage::Vote(vote(1, r, kind, None, 2)));
    }
    assert_eq!(node.round(), 0);
    let b = block(1, r, 2, 2);
    deliver(&mut node, proposal(b.clone(), r, None, &NoopCrypto));
    assert_eq!(node.round(), 0);
    let next = vote(1, r, VoteKind::Prevote, None, 1);
    let out = deliver(&mut node, ProtoMessage::Vote(next));
    assert_eq!(node.round(), r);
    assert_eq!(own_vote(&out, VoteKind::Prevote), Some(Some(b.id())));
}

#[test]
fn quorum_and_wire_roundtrip() {
    let ids = ids(5);
    let mut validators = ids[1..].iter().cloned().rev().collect::<Vec<_>>();
    validators.push(ids[2].clone());
    let node = ProtoState::new(
        ids[0].clone(),
        validators,
        NoopCrypto,
        ProtoConfig::default(),
    );
    assert_eq!(node.quorum(), 4);
    let a = block(1, 0, 1, 7);
    let v = vote(1, 0, VoteKind::Precommit, Some(a.id()), 3);
    let messages = [
        proposal(a.clone(), 0, None, &NoopCrypto),
        ProtoMessage::Vote(v.clone()),
        ProtoMessage::Status(Status {
            height: 1,
            round: 0,
            step: Step::Prevote,
            valid_round: None,
            have_proposal: true,
            prevotes: vec![3],
            precommits: vec![0],
        }),
        ProtoMessage::VoteBatch(vec![v.clone()]),
        ProtoMessage::Committed(Committed {
            block: a,
            round: 0,
            precommits: vec![v],
            more: true,
        }),
    ];
    for (msg, kind) in
        messages
            .into_iter()
            .zip(["proposal", "vote", "status", "vote-batch", "committed"])
    {
        assert_eq!(msg.kind(), kind);
        let bytes = bincode::serialize(&msg).unwrap();
        assert_eq!(bincode::deserialize::<ProtoMessage>(&bytes).unwrap(), msg);
    }
}
