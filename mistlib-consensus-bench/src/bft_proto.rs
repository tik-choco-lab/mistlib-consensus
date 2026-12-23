//! Evaluation-only prototype of the design's voting rules and resend protocol.
//! No durable safety record, reconfiguration, or idle suspension. Not for product use.
//! The driver authenticates message carriers and supplies opaque command bytes.

use mistlib_consensus_core::{hotstuff::crypto::CryptoProvider, NodeId};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::{btree_map::Entry, BTreeMap, BTreeSet, HashMap};

type BlockId = [u8; 32];
const WINDOW: u32 = 4;
const BLOCK_BYTES: usize = 256 * 1024;
const REPLY_BYTES: usize = 1024 * 1024;
const VOTE_BYTES: usize = 128;

#[derive(Clone, Debug)]
pub struct ProtoConfig {
    pub propose_ms: u64,
    pub propose_step_ms: u64,
    pub vote_ms: u64,
    pub vote_step_ms: u64,
    pub status_ms: u64,
    pub status_fanout: usize,
}

impl Default for ProtoConfig {
    fn default() -> Self {
        Self {
            propose_ms: 2000,
            propose_step_ms: 1000,
            vote_ms: 1000,
            vote_step_ms: 500,
            status_ms: 500,
            status_fanout: 8,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Timer {
    Propose { height: u64, round: u32 },
    Prevote { height: u64, round: u32 },
    Precommit { height: u64, round: u32 },
    Status,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub enum ProtoMessage {
    Proposal(Proposal),
    Vote(Vote),
    Status(Status),
    VoteBatch(Vec<Vote>),
    Committed(Committed),
}

impl ProtoMessage {
    pub fn kind(&self) -> &'static str {
        match self {
            Self::Proposal(_) => "proposal",
            Self::Vote(_) => "vote",
            Self::Status(_) => "status",
            Self::VoteBatch(_) => "vote-batch",
            Self::Committed(_) => "committed",
        }
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Block {
    pub height: u64,
    pub round: u32,
    pub proposer: u32,
    pub commands: Vec<Vec<u8>>,
}

impl Block {
    pub fn id(&self) -> BlockId {
        let mut hash = Sha256::new();
        hash.update(b"mistlib/bft-proto/v1/block");
        hash.update(self.height.to_be_bytes());
        hash.update(self.round.to_be_bytes());
        hash.update(self.proposer.to_be_bytes());
        hash.update((self.commands.len() as u64).to_be_bytes());
        for command in &self.commands {
            hash.update((command.len() as u64).to_be_bytes());
            hash.update(command);
        }
        hash.finalize().into()
    }

    fn size(&self) -> usize {
        self.commands
            .iter()
            .try_fold(32usize, |size, cmd| {
                let size = size.saturating_add(8).saturating_add(cmd.len());
                (size <= BLOCK_BYTES).then_some(size)
            })
            .unwrap_or(usize::MAX)
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Proposal {
    pub height: u64,
    pub round: u32,
    pub valid_round: Option<u32>,
    pub block: Block,
    pub signature: Vec<u8>,
}

impl Proposal {
    pub fn digest(&self) -> [u8; 32] {
        digest(
            0,
            self.height,
            self.round,
            self.valid_round,
            Some(self.block.id()),
        )
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub enum VoteKind {
    Prevote,
    Precommit,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Vote {
    pub height: u64,
    pub round: u32,
    pub kind: VoteKind,
    pub block_id: Option<BlockId>,
    pub signer: u32,
    pub signature: Vec<u8>,
}

impl Vote {
    pub fn digest(&self) -> [u8; 32] {
        let kind = match self.kind {
            VoteKind::Prevote => 1,
            VoteKind::Precommit => 2,
        };
        digest(kind, self.height, self.round, None, self.block_id)
    }
}

fn digest(kind: u8, height: u64, round: u32, valid: Option<u32>, id: Option<BlockId>) -> [u8; 32] {
    let mut hash = Sha256::new();
    hash.update(b"mistlib/bft-proto/v1/signature");
    hash.update(b"evaluation"); // Fixed cluster ID.
    hash.update(0u64.to_be_bytes()); // Fixed epoch.
    hash.update([kind]);
    hash.update(height.to_be_bytes());
    hash.update(round.to_be_bytes());
    if kind == 0 {
        hash.update(valid.map_or(-1, i64::from).to_be_bytes());
    }
    hash.update([u8::from(id.is_some())]);
    hash.update(id.unwrap_or_default());
    hash.finalize().into()
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Step {
    Propose,
    Prevote,
    Precommit,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Status {
    pub height: u64,
    pub round: u32,
    pub step: Step,
    pub valid_round: Option<u32>,
    pub have_proposal: bool,
    pub prevotes: Vec<u8>,
    pub precommits: Vec<u8>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Committed {
    pub block: Block,
    pub round: u32,
    pub precommits: Vec<Vote>,
    /// The last block in a bounded reply sets this when the peer has more history.
    pub more: bool,
}

pub enum Input {
    Message {
        from: NodeId,
        msg: ProtoMessage,
    },
    Timer(Timer),
    Commands {
        height: u64,
        round: u32,
        commands: Vec<Vec<u8>>,
    },
}

#[derive(Debug)]
pub enum Effect {
    Send {
        to: NodeId,
        msg: ProtoMessage,
    },
    Broadcast {
        msg: ProtoMessage,
    },
    SetTimer {
        timer: Timer,
        after_ms: u64,
    },
    NeedCommands {
        height: u64,
        round: u32,
    },
    Commit {
        height: u64,
        round: u32,
        commands: Vec<Vec<u8>>,
    },
}

#[derive(Default)]
struct Votes {
    counts: BTreeMap<u32, usize>,
    by_value: BTreeMap<Option<BlockId>, BTreeMap<u32, Vote>>,
    certified: Option<BlockId>,
}

impl Votes {
    fn get(&self, vote: &Vote) -> Option<&Vote> {
        self.by_value.get(&vote.block_id)?.get(&vote.signer)
    }

    fn count(&self, id: Option<BlockId>) -> usize {
        self.by_value.get(&id).map_or(0, BTreeMap::len)
    }

    fn insert(&mut self, vote: Vote, q: usize, force: bool) {
        let id = vote.block_id;
        let count = self.counts.entry(vote.signer).or_default();
        if force || *count < 2 {
            let votes = self.by_value.entry(id).or_default();
            if let Entry::Vacant(slot) = votes.entry(vote.signer) {
                slot.insert(vote);
                *count += 1;
                if votes.len() >= q && id.is_some() {
                    self.certified = id;
                }
            }
        }
    }

    fn prune(&mut self) {
        self.by_value
            .retain(|id, _| id.is_some() && *id == self.certified);
        self.counts.clear();
        if let Some(votes) = self.by_value.get(&self.certified) {
            self.counts.extend(votes.keys().map(|&signer| (signer, 1)));
        }
    }

    fn resend(&self, bitmap: &[u8], q: usize, out: &mut Vec<Vote>) {
        for votes in self.by_value.values() {
            // Send full quorums even if the peer has different votes from the same signers.
            out.extend(
                votes
                    .values()
                    .filter(|v| {
                        votes.len() >= q
                            || bitmap
                                .get(v.signer as usize / 8)
                                .is_none_or(|byte| byte & (1 << (v.signer % 8)) == 0)
                    })
                    .cloned(),
            );
        }
    }
}

#[derive(Default)]
struct Round {
    proposal: Option<(BlockId, Proposal)>,
    prevotes: Votes,
    precommits: Votes,
    seen: BTreeSet<u32>,
}

impl Round {
    fn votes(&self, kind: VoteKind) -> &Votes {
        match kind {
            VoteKind::Prevote => &self.prevotes,
            VoteKind::Precommit => &self.precommits,
        }
    }
}

pub struct ProtoState<C: CryptoProvider> {
    validators: Vec<NodeId>,
    index: HashMap<NodeId, usize>,
    own: u32,
    crypto: C,
    config: ProtoConfig,
    q: usize,
    f: usize,
    started: bool,
    height: u64,
    round: u32,
    phase: Step,
    prevote_timer: bool,
    precommit_timer: bool,
    locked: Option<(u32, BlockId)>,
    valid: Option<u32>,
    rounds: BTreeMap<u32, Round>,
    far: BTreeMap<u32, BTreeMap<u32, ProtoMessage>>,
    far_round: Vec<Option<u32>>,
    skip: u32,
    decision: Option<(Committed, Option<usize>)>,
    history: BTreeMap<u64, Committed>,
    early: Vec<(usize, ProtoMessage)>,
    early_counts: Vec<usize>,
    early_bytes: usize,
    status_offset: usize,
}

impl<C: CryptoProvider> ProtoState<C> {
    pub fn new(id: NodeId, mut validators: Vec<NodeId>, crypto: C, config: ProtoConfig) -> Self {
        validators.push(id.clone());
        validators.sort_unstable_by(|a, b| a.0.cmp(&b.0));
        validators.dedup();
        let n = validators.len();
        let index: HashMap<_, _> = validators.iter().cloned().zip(0..n).collect();
        let own = index[&id] as u32;
        let f = (n - 1) / 3;
        Self {
            validators,
            index,
            own,
            crypto,
            config,
            q: n - f,
            f,
            started: false,
            height: 1,
            round: 0,
            phase: Step::Propose,
            prevote_timer: false,
            precommit_timer: false,
            locked: None,
            valid: None,
            rounds: BTreeMap::new(),
            far: BTreeMap::new(),
            far_round: vec![None; n],
            skip: 0,
            decision: None,
            history: BTreeMap::new(),
            early: Vec::new(),
            early_counts: vec![0; n],
            early_bytes: 0,
            status_offset: own as usize,
        }
    }

    pub fn height(&self) -> u64 {
        self.height
    }
    pub fn round(&self) -> u32 {
        self.round
    }
    pub fn quorum(&self) -> usize {
        self.q
    }
    pub fn is_proposer(&self) -> bool {
        self.proposer(self.height, self.round) == self.own
    }

    fn proposer(&self, height: u64, round: u32) -> u32 {
        let n = self.validators.len() as u64;
        ((height % n + u64::from(round) % n) % n) as u32
    }

    pub fn start(&mut self) -> Vec<Effect> {
        let mut out = Vec::new();
        if !self.started && self.validators.len() >= 4 {
            self.started = true;
            self.enter(0, &mut out);
            self.status_timer(&mut out);
        }
        out
    }

    pub fn step(&mut self, input: Input) -> Vec<Effect> {
        let mut out = Vec::new();
        if !self.started {
            return out;
        }
        let (h, r) = (self.height, self.round);
        match input {
            Input::Message { from, msg } => {
                if let Some(&peer) = self.index.get(&from).filter(|&&i| i != self.own as usize) {
                    self.receive(peer, msg, &mut out);
                }
            }
            Input::Commands {
                height,
                round,
                commands,
            } if (height, round) == (h, r)
                && self.is_proposer()
                && self.valid.is_none()
                && self.rounds[&r].proposal.is_none() =>
            {
                self.propose(
                    Block {
                        height,
                        round,
                        proposer: self.own,
                        commands,
                    },
                    None,
                    &mut out,
                );
            }
            Input::Timer(Timer::Status) => {
                self.status_timer(&mut out);
                self.send_statuses(&mut out);
            }
            Input::Timer(t) if t == self.timer(Step::Propose) && self.phase == Step::Propose => {
                self.vote(VoteKind::Prevote, None, &mut out);
            }
            Input::Timer(t)
                if t == self.timer(Step::Prevote)
                    && self.phase == Step::Prevote
                    && self.prevote_timer =>
            {
                self.vote(VoteKind::Precommit, None, &mut out);
            }
            Input::Timer(t) if t == self.timer(Step::Precommit) && self.precommit_timer => {
                if let Some(next) = r.checked_add(1) {
                    self.enter(next, &mut out);
                }
            }
            _ => {}
        }
        self.drive(&mut out);
        out
    }

    fn enter(&mut self, round: u32, out: &mut Vec<Effect>) {
        let old = self.round.saturating_sub(WINDOW);
        self.round = round;
        self.phase = Step::Propose;
        self.prevote_timer = false;
        self.precommit_timer = false;
        self.rounds.entry(round).or_default();
        self.rounds
            .extract_if(old..round.saturating_sub(WINDOW), |_, state| {
                state.prevotes.prune();
                state.precommits.prune();
                state.seen.clear();
                state.proposal.is_none()
                    && state.prevotes.certified.is_none()
                    && state.precommits.certified.is_none()
            })
            .for_each(drop);
        let upper = round.saturating_add(WINDOW);
        while self.far.first_key_value().is_some_and(|(&r, _)| r <= upper) {
            if let Some((r, messages)) = self.far.pop_first() {
                for (signer, msg) in messages {
                    self.far_round[signer as usize] = None;
                    if r < round.saturating_sub(WINDOW) {
                        continue;
                    }
                    match msg {
                        ProtoMessage::Proposal(p) => self.store_proposal(p.block.id(), p),
                        ProtoMessage::Vote(v) => self.store_vote(v, false),
                        _ => {}
                    }
                }
            }
        }
        let height = self.height;
        self.arm(Step::Propose, out);
        if self.is_proposer() && self.rounds[&round].proposal.is_none() {
            if let Some(r) = self.valid {
                if let Some((_, p)) = &self.rounds[&r].proposal {
                    self.propose(p.block.clone(), Some(r), out);
                }
            } else {
                out.push(Effect::NeedCommands { height, round });
            }
        }
        if round > 0 {
            self.send_statuses(out);
        }
    }

    fn propose(&mut self, block: Block, valid_round: Option<u32>, out: &mut Vec<Effect>) {
        if block.size() > BLOCK_BYTES {
            return;
        }
        let mut p = Proposal {
            height: self.height,
            round: self.round,
            valid_round,
            block,
            signature: Vec::new(),
        };
        let id = p.block.id();
        p.signature = self
            .crypto
            .sign(&digest(0, p.height, p.round, valid_round, Some(id)));
        out.push(Effect::Broadcast {
            msg: ProtoMessage::Proposal(p.clone()),
        });
        self.store_proposal(id, p);
    }

    fn vote(&mut self, kind: VoteKind, block_id: Option<BlockId>, out: &mut Vec<Effect>) {
        self.phase = match kind {
            VoteKind::Prevote => Step::Prevote,
            VoteKind::Precommit => Step::Precommit,
        };
        let mut v = Vote {
            height: self.height,
            round: self.round,
            kind,
            block_id,
            signer: self.own,
            signature: Vec::new(),
        };
        v.signature = self.crypto.sign(&v.digest());
        out.push(Effect::Broadcast {
            msg: ProtoMessage::Vote(v.clone()),
        });
        self.store_vote(v, false);
    }

    fn drive(&mut self, out: &mut Vec<Effect>) {
        loop {
            if let Some((commit, peer)) = self.decision.take() {
                self.commit(commit, peer, out);
                if !self.started {
                    return;
                }
                continue;
            }
            if self.skip > self.round {
                self.enter(self.skip, out);
                continue;
            }
            let r = self.round;
            let state = &self.rounds[&r];
            let proposal = state.proposal.as_ref().map(|(id, p)| (*id, p.valid_round));
            if !self.precommit_timer && state.precommits.counts.len() >= self.q {
                self.precommit_timer = true;
                self.arm(Step::Precommit, out);
            }
            if self.phase == Step::Propose {
                if let Some((id, vr)) = proposal.filter(|&(id, vr)| {
                    vr.is_none_or(|vr| {
                        self.rounds
                            .get(&vr)
                            .is_some_and(|state| state.prevotes.count(Some(id)) >= self.q)
                    })
                }) {
                    let accept = self
                        .locked
                        .is_none_or(|(lr, locked)| locked == id || vr.is_some_and(|vr| lr <= vr));
                    self.vote(VoteKind::Prevote, accept.then_some(id), out);
                    continue;
                }
            } else {
                if self.phase == Step::Prevote
                    && !self.prevote_timer
                    && state.prevotes.counts.len() >= self.q
                {
                    self.prevote_timer = true;
                    self.arm(Step::Prevote, out);
                }
                if let Some((id, _)) =
                    proposal.filter(|&(id, _)| state.prevotes.count(Some(id)) >= self.q)
                {
                    self.valid = Some(r);
                    if self.phase == Step::Prevote {
                        self.locked = Some((r, id));
                        self.vote(VoteKind::Precommit, Some(id), out);
                        continue;
                    }
                } else if self.phase == Step::Prevote && state.prevotes.count(None) >= self.q {
                    self.vote(VoteKind::Precommit, None, out);
                    continue;
                }
            }
            break;
        }
    }

    fn timer(&self, step: Step) -> Timer {
        let (height, round) = (self.height, self.round);
        match step {
            Step::Propose => Timer::Propose { height, round },
            Step::Prevote => Timer::Prevote { height, round },
            Step::Precommit => Timer::Precommit { height, round },
        }
    }

    fn arm(&self, step: Step, out: &mut Vec<Effect>) {
        let (base, slope) = match step {
            Step::Propose => (self.config.propose_ms, self.config.propose_step_ms),
            _ => (self.config.vote_ms, self.config.vote_step_ms),
        };
        out.push(Effect::SetTimer {
            timer: self.timer(step),
            after_ms: base.saturating_add(slope.saturating_mul(self.round.into())),
        });
    }

    fn receive(&mut self, peer: usize, msg: ProtoMessage, out: &mut Vec<Effect>) {
        let height = match &msg {
            ProtoMessage::Status(s) => return self.reply(peer, s, out),
            ProtoMessage::Proposal(p) if p.signature.len() <= 64 => p.height,
            ProtoMessage::Vote(v) if v.signature.len() <= 64 => v.height,
            ProtoMessage::VoteBatch(v) if v.len() <= 8 * self.validators.len() => {
                v.first().map_or(0, |v| v.height)
            }
            ProtoMessage::Committed(c) if c.precommits.len() <= self.validators.len() => {
                c.block.height
            }
            _ => return,
        };
        if height != self.height {
            if self.height.checked_add(1) == Some(height) && self.early_counts[peer] < 6 {
                self.buffer(peer, msg);
            }
            return;
        }
        match msg {
            ProtoMessage::Proposal(p) => self.receive_proposal(p),
            ProtoMessage::Vote(v) => self.receive_vote(v),
            ProtoMessage::VoteBatch(votes) => self.receive_batch(votes),
            ProtoMessage::Committed(c) => self.receive_commit(peer, c),
            ProtoMessage::Status(_) => {}
        }
    }

    fn buffer(&mut self, peer: usize, msg: ProtoMessage) {
        let vote_bytes = |votes: &[Vote]| {
            votes.iter().fold(0usize, |n, v| {
                n.saturating_add(VOTE_BYTES)
                    .saturating_add(v.signature.len())
            })
        };
        let bytes = match &msg {
            ProtoMessage::Proposal(p) => p.block.size().saturating_add(128),
            ProtoMessage::Vote(_) => VOTE_BYTES,
            ProtoMessage::VoteBatch(v) => vote_bytes(v),
            ProtoMessage::Committed(c) => c.block.size().saturating_add(vote_bytes(&c.precommits)),
            ProtoMessage::Status(_) => return,
        };
        if bytes <= REPLY_BYTES && self.early_bytes + bytes <= 8 * REPLY_BYTES {
            self.early.push((peer, msg));
            self.early_counts[peer] += 1;
            self.early_bytes += bytes;
        }
    }

    fn valid_block(&self, block: &Block, round: u32) -> bool {
        block.height == self.height
            && block.round <= round
            && block.size() <= BLOCK_BYTES
            && block.proposer == self.proposer(block.height, block.round)
    }

    fn receive_proposal(&mut self, p: Proposal) {
        let r = p.round;
        let signer = self.proposer(p.height, r);
        let far = r > self.round.saturating_add(WINDOW);
        let already_seen = self.rounds.get(&r).is_some_and(|s| s.proposal.is_some())
            || (far && self.far_round[signer as usize].is_some_and(|old| old > r))
            || matches!(
                self.far.get(&r).and_then(|messages| messages.get(&signer)),
                Some(ProtoMessage::Proposal(_))
            );
        if already_seen
            || (r < self.round.saturating_sub(WINDOW) && !self.rounds.contains_key(&r))
            || p.valid_round.is_some_and(|vr| vr >= r)
            || !self.valid_block(&p.block, p.valid_round.unwrap_or(r))
            || (p.valid_round.is_none() && p.block.round != r)
        {
            return;
        }
        let id = p.block.id();
        if self.crypto.verify(
            &self.validators[signer as usize],
            &digest(0, p.height, r, p.valid_round, Some(id)),
            &p.signature,
        ) {
            if far {
                self.store_far(r, signer, ProtoMessage::Proposal(p));
            } else {
                self.store_proposal(id, p);
            }
        }
    }

    fn store_proposal(&mut self, id: BlockId, p: Proposal) {
        let r = p.round;
        let signer = self.proposer(p.height, r);
        self.rounds
            .entry(r)
            .or_default()
            .proposal
            .get_or_insert((id, p));
        self.seen(r, signer);
        self.check_commit(r);
    }

    fn seen(&mut self, round: u32, signer: u32) {
        if round > self.round {
            let seen = &mut self.rounds.entry(round).or_default().seen;
            seen.insert(signer);
            if seen.len() > self.f {
                self.skip = self.skip.max(round);
            }
        }
    }

    fn store_far(&mut self, round: u32, signer: u32, msg: ProtoMessage) {
        if let Some(old) = self.far_round[signer as usize].replace(round) {
            if let Some(messages) = self.far.get_mut(&old) {
                messages.remove(&signer);
                if messages.is_empty() {
                    self.far.remove(&old);
                }
            }
        }
        let messages = self.far.entry(round).or_default();
        messages.insert(signer, msg);
        if messages.len() > self.f {
            self.skip = self.skip.max(round);
        }
    }

    fn vote_shape(&self, v: &Vote) -> bool {
        v.height == self.height
            && (v.signer as usize) < self.validators.len()
            && v.signature.len() <= 64
    }

    fn verify_vote(&self, v: &Vote) -> bool {
        let held = self
            .rounds
            .get(&v.round)
            .and_then(|s| s.votes(v.kind).get(v));
        let far = self.far.get(&v.round).and_then(|s| s.get(&v.signer));
        held.is_some_and(|old| old.signature == v.signature)
            || matches!(far, Some(ProtoMessage::Vote(old)) if old == v)
            || self.crypto.verify(
                &self.validators[v.signer as usize],
                &v.digest(),
                &v.signature,
            )
    }

    fn receive_vote(&mut self, v: Vote) {
        if !self.vote_shape(&v) || v.round < self.round.saturating_sub(WINDOW) {
            return;
        }
        if v.round > self.round.saturating_add(WINDOW)
            && self.far_round[v.signer as usize].is_some_and(|r| r >= v.round)
        {
            return;
        }
        if let Some(votes) = self.rounds.get(&v.round).map(|s| s.votes(v.kind)) {
            if votes.get(&v).is_some() || votes.counts.get(&v.signer).is_some_and(|&n| n >= 2) {
                return;
            }
        }
        if self.verify_vote(&v) {
            self.store_vote(v, false);
        }
    }

    fn verify_distinct(&self, votes: impl IntoIterator<Item = Vote>) -> BTreeMap<u32, Vote> {
        let mut verified = BTreeMap::new();
        for v in votes {
            if let Entry::Vacant(slot) = verified.entry(v.signer) {
                if self.verify_vote(&v) {
                    slot.insert(v);
                }
            }
        }
        verified
    }

    fn receive_batch(&mut self, votes: Vec<Vote>) {
        let mut groups = BTreeMap::<_, Vec<_>>::new();
        for v in votes.into_iter().filter(|v| self.vote_shape(v)) {
            groups
                .entry((v.round, v.kind, v.block_id))
                .or_default()
                .push(v);
        }
        for ((round, kind, id), group) in groups {
            if id.is_none() || group.len() < self.q {
                for v in group {
                    self.receive_vote(v);
                }
                continue;
            }
            // Check the batch's own signatures before overriding the direct-vote limit.
            let verified = self.verify_distinct(group);
            let existing = self
                .rounds
                .get(&round)
                .and_then(|s| s.votes(kind).certified);
            let force = verified.len() >= self.q && existing.is_none_or(|old| Some(old) == id);
            for v in verified.into_values() {
                self.store_vote(v, force);
            }
        }
    }

    fn store_vote(&mut self, v: Vote, force: bool) {
        let (r, signer, kind) = (v.round, v.signer, v.kind);
        if !force && r > self.round.saturating_add(WINDOW) {
            if self.far_round[signer as usize].is_none_or(|old| old < r) {
                self.store_far(r, signer, ProtoMessage::Vote(v));
            }
            return;
        }
        if !force && r < self.round.saturating_sub(WINDOW) {
            return;
        }
        let state = self.rounds.entry(r).or_default();
        let votes = match kind {
            VoteKind::Prevote => &mut state.prevotes,
            VoteKind::Precommit => &mut state.precommits,
        };
        votes.insert(v, self.q, force);
        self.seen(r, signer);
        if kind == VoteKind::Precommit {
            self.check_commit(r);
        }
    }

    fn check_commit(&mut self, r: u32) {
        let state = &self.rounds[&r];
        let Some((id, p)) = &state.proposal else {
            return;
        };
        let Some(votes) = state.precommits.by_value.get(&Some(*id)) else {
            return;
        };
        if self.decision.is_none() && votes.len() >= self.q {
            let c = Committed {
                block: p.block.clone(),
                round: r,
                precommits: votes.values().take(self.q).cloned().collect(),
                more: false,
            };
            self.decision = Some((c, None));
        }
    }

    fn receive_commit(&mut self, peer: usize, mut c: Committed) {
        if self.decision.is_some()
            || c.precommits.len() < self.q
            || !self.valid_block(&c.block, c.round)
        {
            return;
        }
        let id = Some(c.block.id());
        let votes = c.precommits.into_iter().filter(|v| {
            self.vote_shape(v)
                && v.round == c.round
                && v.kind == VoteKind::Precommit
                && v.block_id == id
        });
        let verified = self.verify_distinct(votes);
        if verified.len() >= self.q {
            let next = c.more.then_some(peer);
            c.more = false;
            c.precommits = verified.into_values().take(self.q).collect();
            self.decision = Some((c, next));
        }
    }

    fn commit(&mut self, c: Committed, next: Option<usize>, out: &mut Vec<Effect>) {
        out.push(Effect::Commit {
            height: self.height,
            round: c.round,
            commands: c.block.commands.clone(),
        });
        self.history.insert(self.height, c);
        let Some(height) = self.height.checked_add(1) else {
            self.started = false;
            return;
        };
        self.height = height;
        self.round = 0;
        self.skip = 0;
        self.locked = None;
        self.valid = None;
        self.rounds.clear();
        self.far.clear();
        self.far_round.fill(None);
        self.enter(0, out);
        if let Some(peer) = next {
            self.send(peer, ProtoMessage::Status(self.status()), out);
        }
        self.early_bytes = 0;
        self.early_counts.fill(0);
        for (peer, msg) in std::mem::take(&mut self.early) {
            if self.decision.is_some() {
                break;
            }
            self.receive(peer, msg, out);
        }
    }

    fn status_timer(&self, out: &mut Vec<Effect>) {
        out.push(Effect::SetTimer {
            timer: Timer::Status,
            after_ms: self.config.status_ms,
        });
    }

    fn send(&self, peer: usize, msg: ProtoMessage, out: &mut Vec<Effect>) {
        out.push(Effect::Send {
            to: self.validators[peer].clone(),
            msg,
        });
    }

    fn status(&self) -> Status {
        let state = &self.rounds[&self.round];
        let bitmap = |votes: &Votes| {
            let mut bits = vec![0; self.validators.len().div_ceil(8)];
            for &signer in votes.counts.keys() {
                bits[signer as usize / 8] |= 1 << (signer % 8);
            }
            bits
        };
        Status {
            height: self.height,
            round: self.round,
            step: self.phase,
            valid_round: self.valid,
            have_proposal: state.proposal.is_some(),
            prevotes: bitmap(&state.prevotes),
            precommits: bitmap(&state.precommits),
        }
    }

    fn send_statuses(&mut self, out: &mut Vec<Effect>) {
        let status = self.status();
        let peers = self.validators.len() - 1;
        for _ in 0..self.config.status_fanout.min(peers) {
            self.status_offset = (self.status_offset + 1) % peers;
            let peer = self.status_offset + usize::from(self.status_offset >= self.own as usize);
            self.send(peer, ProtoMessage::Status(status.clone()), out);
        }
    }

    fn reply(&self, peer: usize, status: &Status, out: &mut Vec<Effect>) {
        if status.height == 0 || status.height > self.height {
            return;
        }
        if status.height < self.height {
            let size = |c: &Committed| c.block.size() + c.precommits.len() * VOTE_BYTES;
            let mut bytes = 0;
            let mut blocks = self.history.range(status.height..).take(32).peekable();
            while let Some((_, c)) = blocks.next() {
                bytes += size(c);
                if bytes > REPLY_BYTES {
                    break;
                }
                let mut c = c.clone();
                c.more = c.block.height + 1 < self.height
                    && blocks
                        .peek()
                        .is_none_or(|(_, next)| bytes + size(next) > REPLY_BYTES);
                self.send(peer, ProtoMessage::Committed(c), out);
            }
            return;
        }

        let valid = self
            .valid
            .filter(|&r| status.valid_round.is_none_or(|old| r > old));
        let mut rounds = BTreeSet::from([status.round]);
        rounds.extend(valid);
        if self.round > status.round {
            rounds.insert(self.round);
        }

        // Include the particular POL each re-proposal needs, even after valid advances.
        let mut proofs = BTreeSet::new();
        for &r in &rounds {
            let Some(state) = self.rounds.get(&r) else {
                continue;
            };
            let current = r == status.round;
            if let Some((id, p)) = &state.proposal {
                if !current || !status.have_proposal || valid == Some(r) {
                    self.send(peer, ProtoMessage::Proposal(p.clone()), out);
                }
                if let Some(vr) = p.valid_round.filter(|vr| !rounds.contains(vr)) {
                    proofs.insert((vr, *id));
                }
            }
            let mut votes = Vec::new();
            state.prevotes.resend(
                if current { &status.prevotes } else { &[] },
                self.q,
                &mut votes,
            );
            state.precommits.resend(
                if current { &status.precommits } else { &[] },
                self.q,
                &mut votes,
            );
            if !votes.is_empty() {
                self.send(peer, ProtoMessage::VoteBatch(votes), out);
            }
        }
        for (r, id) in proofs {
            if let Some(votes) = self
                .rounds
                .get(&r)
                .and_then(|s| s.prevotes.by_value.get(&Some(id)))
                .filter(|votes| votes.len() >= self.q)
            {
                self.send(
                    peer,
                    ProtoMessage::VoteBatch(votes.values().cloned().collect()),
                    out,
                );
            }
        }
    }
}
