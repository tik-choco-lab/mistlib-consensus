//! Faulty validators that cooperate, see everything they receive and sign
//! whatever they like.

use crate::world::{key, World};
use mistlib_consensus_core::bft::*;
use rand::{seq::SliceRandom, Rng};
use std::collections::BTreeMap;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Behavior {
    /// Never sends anything.
    Silent,
    /// Votes for different blocks, or nil, towards different peers.
    DoubleVote,
    /// Sends different, invalid or falsely justified proposals.
    EvilLeader,
    /// All of the above, plus replays, forged quorums and false statuses.
    Everything,
}

impl Behavior {
    pub const ALL: [Self; 4] = [
        Self::Silent,
        Self::DoubleVote,
        Self::EvilLeader,
        Self::Everything,
    ];
}

pub struct Adversary {
    pub nodes: Vec<usize>,
    pub behavior: Behavior,
    ids: Vec<ValidatorId>,
    cluster: ClusterId,
    /// Highest epoch, height, and parent block seen.
    position: (u64, u64),
    parent: BlockId,
    round: u32,
    blocks: BTreeMap<BlockId, Block>,
    votes: Vec<Vote>,
    old: Vec<Message>,
}

impl Adversary {
    pub fn new(genesis: &Genesis, nodes: Vec<usize>, behavior: Behavior) -> Self {
        Self {
            ids: nodes.iter().map(|i| key(*i).id()).collect(),
            nodes,
            behavior,
            cluster: genesis.cluster(),
            position: (0, 1),
            parent: BlockId(genesis.cluster().0),
            round: 0,
            blocks: BTreeMap::new(),
            votes: Vec::new(),
            old: Vec::new(),
        }
    }

    pub fn owns(&self, id: &ValidatorId) -> bool {
        self.ids.contains(id)
    }

    fn advance(&mut self, epoch: u64, height: u64, round: u32) {
        if height > self.position.1 {
            self.position = (epoch, height);
            self.round = 0;
            self.blocks.clear();
            self.votes.clear();
        }
        // Its own far-future votes come back to it; do not follow those.
        if height == self.position.1 && round < 1 << 20 {
            self.round = self.round.max(round);
        }
    }

    pub fn observe(&mut self, message: &Message) {
        if self.old.len() < 200 {
            self.old.push(message.clone());
        }
        match message {
            Message::Proposal(p) => {
                self.advance(p.header.epoch, p.header.height, p.header.round);
                if p.header.height == self.position.1 {
                    self.parent = p.block.parent;
                    self.blocks.insert(p.header.block, p.block.clone());
                }
            }
            Message::Votes(votes) => {
                for vote in votes {
                    self.advance(vote.epoch, vote.height, vote.round);
                    if vote.height == self.position.1 {
                        self.votes.push(*vote);
                    }
                }
            }
            Message::Status(s) => self.advance(s.epoch, s.height, s.round),
            Message::Committed(c) if c.block.height + 1 >= self.position.1 => {
                self.advance(c.block.epoch, c.block.height + 1, 0);
                self.parent = c.block.id(&self.cluster);
            }
            _ => {}
        }
    }

    pub fn act(world: &mut World) {
        if world.adversary.behavior == Behavior::Silent {
            return;
        }
        let set = world
            .correct()
            .iter()
            .filter_map(|i| world.nodes[*i].engine.as_ref())
            .map(|e| e.progress())
            .max_by_key(|p| p.height)
            .map(|p| p.validators);
        let Some(set) = set else { return };
        for me in world.adversary.nodes.clone() {
            let behavior = world.adversary.behavior;
            let key = key(me);
            if behavior != Behavior::EvilLeader {
                Self::double_vote(world, me, &key);
            }
            if behavior != Behavior::DoubleVote {
                Self::evil_proposals(world, me, &key, &set);
            }
            if behavior == Behavior::Everything {
                Self::noise(world, me, &key);
            }
        }
    }

    fn some_round(world: &mut World) -> u32 {
        let round = world.adversary.round;
        round.saturating_sub(1) + world.rng.gen_range(0..3)
    }

    fn double_vote(world: &mut World, me: usize, key: &ValidatorKey) {
        let mut choices: Vec<Option<BlockId>> =
            world.adversary.blocks.keys().copied().map(Some).collect();
        choices.push(None);
        let round = Self::some_round(world);
        let (epoch, height) = world.adversary.position;
        for to in world.correct() {
            for kind in [VoteKind::Prevote, VoteKind::Precommit] {
                if world.rng.gen_bool(0.3) {
                    continue; // Withhold it from this peer.
                }
                let block = *choices.choose(&mut world.rng).unwrap();
                let at = (epoch, height, round);
                let vote = Vote::sign_unchecked(&world.adversary.cluster, key, kind, at, block);
                world.adversary.votes.push(vote);
                world.attack(me, to, Message::Votes(vec![vote]));
            }
        }
    }

    fn evil_proposals(world: &mut World, me: usize, key: &ValidatorKey, set: &ValidatorSet) {
        let (epoch, height) = world.adversary.position;
        let Some(round) = (0..=world.adversary.round + 1)
            .rev()
            .find(|r| set.proposer(height, *r) == key.id())
        else {
            return;
        };
        for to in world.correct() {
            let known: Vec<_> = world.adversary.blocks.values().cloned().collect();
            let mut block = match known.choose(&mut world.rng) {
                Some(block) if world.rng.gen_bool(0.5) => block.clone(),
                _ => Block {
                    height,
                    epoch,
                    parent: world.adversary.parent,
                    payload: Payload::Commands(vec![Command {
                        nonce: [world.rng.gen_range(0..4); 16],
                        data: b"evil".to_vec(),
                    }]),
                },
            };
            if world.rng.gen_bool(0.2) {
                block.parent = BlockId([7; 32]); // Invalid.
            }
            let valid_round = world
                .rng
                .gen_bool(0.4)
                .then(|| world.rng.gen_range(0..=round));
            let cluster = world.adversary.cluster;
            let id = block.id(&cluster);
            world.adversary.blocks.insert(id, block.clone());
            let proposal = Proposal::sign_unchecked(&cluster, key, round, valid_round, block);
            world.attack(me, to, Message::Proposal(proposal));
        }
    }

    fn noise(world: &mut World, me: usize, key: &ValidatorKey) {
        for to in world.correct() {
            // Replay something old.
            if let Some(message) = world.adversary.old.choose(&mut world.rng).cloned() {
                world.attack(me, to, message);
            }
            // Relay correct votes selectively.
            if let Some(vote) = world.adversary.votes.choose(&mut world.rng).copied() {
                world.attack(me, to, Message::Votes(vec![vote]));
                // A "quorum" of repeated or relabelled votes.
                let mut fake = vec![vote; 3];
                world.attack(me, to, Message::Quorum(fake.clone()));
                fake[1].voter = key.id();
                fake[2].kind = VoteKind::Precommit;
                world.attack(me, to, Message::Quorum(fake));
            }
            Self::damaged_quorums(world, me, to);
            let (epoch, height) = world.adversary.position;
            let round = world.rng.gen();
            let status = Message::Status(Status {
                epoch,
                height: height + world.rng.gen_range(0..2),
                round: if world.rng.gen() { round } else { 0 },
                has_proposal: world.rng.gen(),
                prevotes: world.rng.gen(),
                precommits: world.rng.gen(),
                valid_round: None,
                has_prevote_quorum: false,
                wanted_quorum: Some(world.rng.gen_range(0..4)),
                has_precommit_quorum: false,
                pending: vec![],
                has_reconfigure: false,
            });
            world.attack(me, to, status);
            // A vote from the far future must not drag anyone along.
            let at = (epoch, height, u32::MAX - world.rng.gen_range(0..2));
            let vote =
                Vote::sign_unchecked(&world.adversary.cluster, key, VoteKind::Precommit, at, None);
            world.attack(me, to, Message::Votes(vec![vote]));
        }
    }

    /// Real quorums in which the receiver's own vote, which it might not
    /// check again, carries somebody else's signature.
    fn damaged_quorums(world: &mut World, me: usize, to: usize) {
        let mut groups: BTreeMap<_, BTreeMap<ValidatorId, Vote>> = BTreeMap::new();
        for vote in &world.adversary.votes {
            if let Some(block) = vote.block {
                groups
                    .entry((vote.kind, vote.round, block))
                    .or_default()
                    .insert(vote.voter, *vote);
            }
        }
        let target = key(to).id();
        for ((kind, _, block), mut votes) in groups {
            let Some(other) = votes.values().find(|v| v.voter != target).copied() else {
                continue;
            };
            if let Some(own) = votes.get_mut(&target) {
                own.signature = other.signature;
            }
            let votes: Vec<_> = votes.into_values().collect();
            let body = world.adversary.blocks.get(&block).cloned();
            let message = match (kind, body) {
                (VoteKind::Precommit, Some(block)) => Message::Committed(CommittedBlock {
                    block,
                    precommits: votes,
                }),
                (VoteKind::Prevote, Some(block)) => Message::ValidBlock {
                    block,
                    prevotes: votes,
                },
                _ => Message::Quorum(votes),
            };
            world.attack(me, to, message);
        }
    }
}
