//! The sans-IO engine: voting rules, resending and catch-up.
//!
//! [`Engine::step`] turns one [`Input`] into a list of [`Effect`]s. It never
//! touches a clock, the network, storage or randomness, so the same inputs
//! always give the same effects. The voting rules follow Algorithm 1 of
//! *The latest gossip on BFT consensus* (arXiv:1807.04938) with a quorum of
//! `n - f`; `docs/bft-engine-design.ja.md` explains the additions.

use super::crypto::{BlockId, ClusterId, CommandId, ValidatorId, ValidatorKey};
use super::mempool::{Mempool, SubmitError};
use super::safety::{Intent, Lock, SafetyRecord, ValidBlock};
use super::storage::{PersistRecord, Recovered, StoredBlock, Tip};
use super::tally::{Added, Tally};
use super::types::*;
use mistlib_core::types::{HostSendSync, NodeId};
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet, VecDeque};
use std::sync::Arc;

#[cfg(all(test, not(target_arch = "wasm32")))]
mod model_tests;

/// Rounds of votes kept behind the current one.
const KEPT_ROUNDS: u32 = 8;
/// Messages of the next height kept per peer until this height is decided.
const EARLY_MESSAGES_PER_PEER: usize = 4 * MAX_VALIDATORS;
/// Status messages of one peer answered between two ticks.
const REPLIES_PER_TICK: u8 = 4;
/// Conflicts reported per validator and height.
const REPORTS_PER_VALIDATOR: usize = 8;
/// Decided blocks sent to a peer that is behind, per reply.
pub(crate) const BLOCKS_PER_REPLY: u64 = 16;
/// Pending commands resent to one peer per reply.
const COMMANDS_PER_REPLY: usize = 32;
/// Ticks before a command missing in a peer's status is sent again. The node
/// that took it in sent it to everyone, and that copy needs time to arrive.
const COMMAND_RESEND_TICKS: u64 = 2;

/// Timing. These values affect progress, never safety.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct BftConfig {
    /// Wait for a proposal: `propose_ms + round * propose_step_ms`.
    pub propose_ms: u64,
    pub propose_step_ms: u64,
    /// Wait for stragglers once a quorum voted, for each voting step.
    pub vote_ms: u64,
    pub vote_step_ms: u64,
    /// Interval of status messages, which repair lost messages.
    pub status_interval_ms: u64,
}

impl Default for BftConfig {
    fn default() -> Self {
        Self {
            propose_ms: 2000,
            propose_step_ms: 1000,
            vote_ms: 1000,
            vote_step_ms: 500,
            status_interval_ms: 500,
        }
    }
}

impl BftConfig {
    fn after(&self, kind: TimerKind, round: u32) -> u64 {
        let (base, step) = match kind {
            TimerKind::Propose => (self.propose_ms, self.propose_step_ms),
            _ => (self.vote_ms, self.vote_step_ms),
        };
        base.saturating_add(step.saturating_mul(u64::from(round)))
    }
}

/// Decides whether a command may enter the log.
///
/// The answer must depend only on the bytes: every correct validator has to
/// give the same one, whatever it has applied so far. Check anything that
/// depends on application state when applying the command.
pub trait CommandValidator: HostSendSync {
    fn is_valid(&self, command: &[u8]) -> bool;
}

/// Accepts every command within the size limit.
#[derive(Debug, Clone, Copy, Default)]
pub struct AcceptAll;

impl CommandValidator for AcceptAll {
    fn is_valid(&self, _command: &[u8]) -> bool {
        true
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum TimerKind {
    Propose,
    Prevote,
    Precommit,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum TimerId {
    /// The periodic status message.
    Status,
    Round {
        kind: TimerKind,
        height: u64,
        round: u32,
    },
}

#[derive(Debug, Clone)]
#[allow(clippy::large_enum_variant)] // Inputs are moved once, never stored.
pub enum Input {
    Received {
        from: NodeId,
        message: Message,
    },
    /// Timers are never cancelled; the engine ignores the ones it outgrew.
    Timer(TimerId),
    PeerConnected(NodeId),
    PeerDisconnected(NodeId),
}

/// An instruction to the driver, to be carried out in list order.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Effect {
    /// Must be durable before any later effect runs. If it fails, the driver
    /// drops the later effects and calls [`Engine::halt`].
    Persist(Box<PersistRecord>),
    Send {
        to: NodeId,
        message: Message,
    },
    Broadcast(Message),
    /// Send `to` the stored blocks from `from_height` on.
    ServeBlocks {
        to: NodeId,
        from_height: u64,
    },
    SetTimer {
        id: TimerId,
        after_ms: u64,
    },
    /// A new block was decided and is durable.
    Decided {
        height: u64,
    },
    Misbehavior(Evidence),
    /// The engine stopped for good; see [`HaltReason`].
    Halted(HaltReason),
}

/// Why a node stopped taking part. Restarting does not repair any of these.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum HaltReason {
    #[error("the voting record could not be stored: {0}. Next step: Check the device's storage and restart the node.")]
    Storage(String),
    #[error("this validator's key signed votes that its record does not contain. Next step: Check for a second copy of the node or a restored backup, then rejoin with a new key.")]
    KeyUsedElsewhere,
    #[error("two blocks were decided at height {height}. More than a third of the validators are faulty. Next step: Check the reported evidence and rebuild the cluster.")]
    ConflictingDecision { height: u64 },
    #[error("a block that this node considers invalid was decided at height {height}. Next step: Check that every node runs the same version and command rules.")]
    InvalidDecision { height: u64 },
    #[error(
        "internal rule violation: {0}. Next step: Check for a newer version and report this error."
    )]
    Internal(&'static str),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum Step {
    Propose,
    Prevote,
    Precommit,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Hash)]
struct RoundState {
    proposal: Option<ProposalHeader>,
    /// Whether the proposal's block passed validation.
    proposal_valid: bool,
    prevotes: Tally,
    precommits: Tally,
    prevote_timer: bool,
    precommit_timer: bool,
}

impl RoundState {
    fn tally(&mut self, kind: VoteKind) -> &mut Tally {
        match kind {
            VoteKind::Prevote => &mut self.prevotes,
            VoteKind::Precommit => &mut self.precommits,
        }
    }
}

#[derive(Debug, Clone, Default)]
struct Peer {
    replies: u8,
    /// Height last served and the tick it happened in.
    served: Option<(u64, u64)>,
    /// End of the command queue when the peer connected. It was not there when
    /// the commands before that were sent out.
    joined: u64,
    early: VecDeque<Message>,
}

/// A read-only view of the engine for display and tests.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Progress {
    /// Height being decided; everything below it is final.
    pub height: u64,
    pub round: u32,
    pub step: Step,
    pub validators: ValidatorSet,
    pub is_validator: bool,
    /// Who proposes in this round. For display only.
    pub proposer: ValidatorId,
    /// Sequence number of the last decided command, 0 if none.
    pub last_sequence: u64,
    pub halted: Option<HaltReason>,
}

#[derive(Clone)]
pub struct Engine {
    key: ValidatorKey,
    me: ValidatorId,
    config: BftConfig,
    validator: Arc<dyn CommandValidator>,

    tip: Tip,
    committed_ids: HashSet<CommandId>,
    mempool: Mempool,
    reconfigure: Option<Reconfigure>,

    /// What has been signed. `record.round` may lag behind `round`.
    record: SafetyRecord,
    round: u32,
    step: Step,
    /// Whether this height has started. An idle cluster stays silent.
    active: bool,
    valid: Option<ValidBlock>,
    /// Votes that justified entering the current round.
    entry: Vec<Vote>,
    rounds: BTreeMap<u32, RoundState>,
    /// Latest votes of voters that are further ahead than the next round.
    ahead: BTreeMap<ValidatorId, Vec<Vote>>,
    /// Validated block bodies of this height.
    blocks: HashMap<BlockId, Block>,
    reported: HashSet<(ValidatorId, u32, Option<VoteKind>)>,

    /// Keyed by node ID, in a fixed order to keep the engine deterministic.
    peers: BTreeMap<String, Peer>,
    tick: u64,
    halted: Option<HaltReason>,
}

impl Engine {
    pub fn new(
        key: ValidatorKey,
        config: BftConfig,
        validator: Arc<dyn CommandValidator>,
        recovered: Recovered,
    ) -> Self {
        let record = recovered.safety;
        let mut engine = Self {
            me: key.id(),
            key,
            config,
            validator,
            tip: recovered.tip,
            committed_ids: recovered.committed_ids,
            mempool: Mempool::default(),
            reconfigure: None,
            round: record.round,
            step: match (&record.prevote, &record.precommit) {
                (_, Some(_)) => Step::Precommit,
                (Some(_), None) => Step::Prevote,
                (None, None) => Step::Propose,
            },
            active: record.has_signed(),
            valid: record.valid.clone(),
            entry: record.entry.clone(),
            rounds: BTreeMap::new(),
            ahead: BTreeMap::new(),
            blocks: HashMap::new(),
            reported: HashSet::new(),
            peers: BTreeMap::new(),
            tick: 0,
            halted: None,
            record,
        };
        engine.restore_votes();
        engine
    }

    /// Puts the recorded messages back where peers can ask for them.
    fn restore_votes(&mut self) {
        let record = self.record.clone();
        let cluster = self.tip.cluster;
        for block in [
            record.locked.map(|lock| lock.block),
            record.valid.as_ref().map(|valid| valid.block.clone()),
            record.proposal.as_ref().map(|p| p.block.clone()),
        ]
        .into_iter()
        .flatten()
        {
            self.blocks.insert(block.id(&cluster), block);
        }
        if let Some(proposal) = record.proposal {
            let round = self.rounds.entry(record.round).or_default();
            round.proposal = Some(proposal.header);
            round.proposal_valid = true;
        }
        if let Some(valid) = record.valid {
            let id = valid.block.id(&cluster);
            let round = self.rounds.entry(valid.round).or_default();
            round.prevotes.adopt(id, valid.prevotes);
        }
        for vote in record
            .entry
            .into_iter()
            .chain(record.prevote)
            .chain(record.precommit)
        {
            self.insert_vote(vote);
        }
    }

    /// First effects after construction.
    pub fn start(&mut self) -> Vec<Effect> {
        let mut out = vec![Effect::SetTimer {
            id: TimerId::Status,
            after_ms: self.config.status_interval_ms,
        }];
        if self.active && self.step == Step::Propose {
            self.arm(TimerKind::Propose, &mut out);
        }
        // Peers may have missed what was signed right before the restart.
        if let Some(proposal) = &self.record.proposal {
            out.push(Effect::Broadcast(Message::Proposal(proposal.clone())));
        }
        let votes: Vec<_> = [self.record.prevote, self.record.precommit]
            .into_iter()
            .flatten()
            .collect();
        if !votes.is_empty() {
            out.push(Effect::Broadcast(Message::Votes(votes)));
        }
        out.push(Effect::Broadcast(Message::Status(self.status())));
        self.advance(&mut out);
        out
    }

    pub fn progress(&self) -> Progress {
        let validators = &self.tip.validators;
        Progress {
            height: self.height(),
            round: self.round,
            step: self.step,
            is_validator: validators.contains(&self.me),
            proposer: validators.proposer(self.height(), self.round),
            validators: validators.clone(),
            last_sequence: self.tip.next_sequence - 1,
            halted: self.halted.clone(),
        }
    }

    pub fn tip(&self) -> &Tip {
        &self.tip
    }

    pub fn record(&self) -> &SafetyRecord {
        &self.record
    }

    fn cluster(&self) -> &ClusterId {
        &self.tip.cluster
    }

    fn set(&self) -> &ValidatorSet {
        &self.tip.validators
    }

    fn height(&self) -> u64 {
        self.tip.height + 1
    }

    // ---- inputs -------------------------------------------------------

    pub fn step(&mut self, input: Input) -> Vec<Effect> {
        let mut out = Vec::new();
        if self.halted.is_some() {
            return out;
        }
        let before = (self.height(), self.round);
        match input {
            Input::Received { from, message } => {
                // Only connected peers have a budget; ignore everyone else.
                if self.peers.contains_key(&from.0) {
                    self.on_message(&from, message, &mut out);
                }
            }
            Input::Timer(id) => self.on_timer(id, &mut out),
            Input::PeerConnected(peer) => {
                self.peers.entry(peer.0.clone()).or_default().joined = self.mempool.end();
                out.push(Effect::Send {
                    to: peer,
                    message: Message::Status(self.status()),
                });
            }
            Input::PeerDisconnected(peer) => {
                self.peers.remove(&peer.0);
            }
        }
        self.advance(&mut out);
        if self.halted.is_none() && (self.height(), self.round) != before {
            out.push(Effect::Broadcast(Message::Status(self.status())));
        }
        out
    }

    /// Queues a command for the log and passes it to the peers. Returns its
    /// ID; the command is final only once it shows up as decided.
    pub fn submit(&mut self, command: Command) -> Result<(CommandId, Vec<Effect>), SubmitError> {
        let mut out = Vec::new();
        if let Some(reason) = &self.halted {
            return Err(SubmitError::Halted(reason.clone()));
        }
        let id = command.id();
        if self.committed_ids.contains(&id) || self.mempool.contains(&id) {
            return Ok((id, out));
        }
        if command.data.len() > MAX_COMMAND_BYTES {
            return Err(SubmitError::TooLarge);
        }
        if !self.validator.is_valid(&command.data) {
            return Err(SubmitError::Rejected);
        }
        self.mempool.insert(None, id, command.clone(), self.tick)?;
        out.push(Effect::Broadcast(Message::Command(command)));
        self.advance(&mut out);
        Ok((id, out))
    }

    /// Signs a membership change on top of the current validator set.
    pub fn approve(&self, change: &MembershipChange) -> Result<Approval, MembershipError> {
        if self.halted.is_some() {
            return Err(MembershipError::Halted);
        }
        Reconfigure::approve(self.cluster(), self.set(), change, &self.key)
    }

    /// Queues a membership change that carries enough approvals.
    pub fn submit_reconfigure(
        &mut self,
        change: Reconfigure,
    ) -> Result<Vec<Effect>, MembershipError> {
        if self.halted.is_some() {
            return Err(MembershipError::Halted);
        }
        if change.next_set(self.cluster(), self.set()).is_none() {
            return Err(MembershipError::DoesNotApply);
        }
        self.reconfigure = Some(change.clone());
        let mut out = vec![Effect::Broadcast(Message::Reconfigure(change))];
        self.advance(&mut out);
        Ok(out)
    }

    /// Stops the engine for good. The driver calls this if a write fails.
    pub fn halt(&mut self, reason: HaltReason) -> Vec<Effect> {
        let mut out = Vec::new();
        self.stop(reason, &mut out);
        out
    }

    fn stop(&mut self, reason: HaltReason, out: &mut Vec<Effect>) {
        if self.halted.is_none() {
            self.halted = Some(reason.clone());
            out.push(Effect::Halted(reason));
        }
    }

    fn on_timer(&mut self, id: TimerId, out: &mut Vec<Effect>) {
        match id {
            TimerId::Status => {
                self.tick += 1;
                for peer in self.peers.values_mut() {
                    peer.replies = 0;
                }
                out.push(Effect::SetTimer {
                    id,
                    after_ms: self.config.status_interval_ms,
                });
                out.push(Effect::Broadcast(Message::Status(self.status())));
            }
            TimerId::Round {
                kind,
                height,
                round,
            } if (height, round) == (self.height(), self.round) => match kind {
                TimerKind::Propose if self.step == Step::Propose => {
                    self.prevote(None, None, out);
                }
                TimerKind::Prevote if self.step == Step::Prevote => {
                    self.precommit(None, out);
                }
                TimerKind::Precommit => {
                    if let Some(next) = round.checked_add(1) {
                        let entry = self
                            .rounds
                            .get(&round)
                            .map(|r| r.precommits.all())
                            .unwrap_or_default();
                        self.start_round(next, entry, out);
                    }
                }
                _ => {}
            },
            TimerId::Round { .. } => {}
        }
    }

    fn on_message(&mut self, from: &NodeId, message: Message, out: &mut Vec<Effect>) {
        if self.keep_for_next_height(from, &message) {
            return;
        }
        match message {
            Message::Command(command) => self.on_command(from, command),
            Message::Reconfigure(change) => {
                if self.reconfigure.is_none()
                    && change.next_set(self.cluster(), self.set()).is_some()
                {
                    self.reconfigure = Some(change);
                }
            }
            Message::Proposal(proposal) => self.on_proposal(proposal, out),
            Message::Votes(votes) => {
                if votes.len() <= MAX_VOTES_PER_MESSAGE {
                    for vote in votes {
                        self.on_vote(vote, out);
                    }
                }
            }
            Message::Quorum(votes) => {
                self.on_quorum(votes, out);
            }
            Message::ValidBlock { block, prevotes } => {
                let id = block.id(self.cluster());
                let matches = prevotes
                    .first()
                    .is_some_and(|v| (v.kind, v.block) == (VoteKind::Prevote, Some(id)));
                if matches && self.on_quorum(prevotes, out) && self.is_valid_block(&block) {
                    self.blocks.insert(id, block);
                }
            }
            Message::Status(status) => self.on_status(from, status, out),
            Message::Committed(committed) => self.on_committed(committed, out),
        }
    }

    /// Holds back votes and proposals of the next height, which arrive when a
    /// peer decided first. The peer resends them anyway; this saves the wait.
    fn keep_for_next_height(&mut self, from: &NodeId, message: &Message) -> bool {
        let next = self.height() + 1;
        let (height, is_proposal) = match message {
            Message::Proposal(p) => (p.header.height, true),
            Message::Votes(votes) if votes.len() == 1 => (votes[0].height, false),
            _ => return false,
        };
        if height != next {
            return false;
        }
        if let Some(peer) = self.peers.get_mut(&from.0) {
            let has_proposal = || peer.early.iter().any(|m| matches!(m, Message::Proposal(_)));
            if peer.early.len() < EARLY_MESSAGES_PER_PEER && !(is_proposal && has_proposal()) {
                peer.early.push_back(message.clone());
            }
        }
        true
    }

    fn on_command(&mut self, from: &NodeId, command: Command) {
        let id = command.id();
        if command.data.len() <= MAX_COMMAND_BYTES
            && !self.committed_ids.contains(&id)
            && !self.mempool.contains(&id)
            && self.validator.is_valid(&command.data)
        {
            // A full queue drops the command; its owner keeps offering it.
            let _ = self.mempool.insert(Some(from), id, command, self.tick);
        }
    }

    fn on_proposal(&mut self, proposal: Proposal, out: &mut Vec<Effect>) {
        let Proposal { header, block } = proposal;
        let in_window = header.round.saturating_add(KEPT_ROUNDS) >= self.round
            && header.round <= self.round.saturating_add(1);
        if (header.height, header.epoch) != (self.height(), self.set().epoch)
            || !in_window
            || header.proposer != self.set().proposer(header.height, header.round)
            || block.id(self.cluster()) != header.block
        {
            return;
        }
        let known = self.rounds.get(&header.round).and_then(|r| r.proposal);
        if known == Some(header) || !header.verify(self.cluster()) {
            return;
        }
        if header.proposer == self.me
            && self.record.proposal.as_ref().map(|p| p.header) != Some(header)
        {
            // An older proposal of ours is fine; a newer or different one is not.
            if header.round >= self.record.round {
                self.stop(HaltReason::KeyUsedElsewhere, out);
                return;
            }
        }
        if let Some(known) = known {
            if (known.block, known.valid_round) != (header.block, header.valid_round) {
                self.report(
                    (header.proposer, header.round, None),
                    Evidence::Proposals(known, header),
                    out,
                );
                // The first proposal stands, but a body that a quorum voted
                // for is needed no matter how it got here.
                if self.has_quorum_for(&header.block) && self.is_valid_block(&block) {
                    self.blocks.insert(header.block, block);
                }
            }
            return;
        }
        let valid = header.valid_round.is_none_or(|vr| vr < header.round)
            && (self.blocks.contains_key(&header.block) || self.is_valid_block(&block));
        let round = self.rounds.entry(header.round).or_default();
        round.proposal = Some(header);
        round.proposal_valid = valid;
        if valid {
            self.blocks.insert(header.block, block);
        }
    }

    fn has_quorum_for(&self, id: &BlockId) -> bool {
        self.rounds.values().any(|r| {
            r.prevotes.quorum_block() == Some(*id) || r.precommits.quorum_block() == Some(*id)
        })
    }

    /// Whether a block may be decided at the current height.
    fn is_valid_block(&self, block: &Block) -> bool {
        if (block.height, block.epoch, block.parent)
            != (self.height(), self.set().epoch, self.tip.block)
        {
            return false;
        }
        match &block.payload {
            Payload::Reconfigure(change) => change.next_set(self.cluster(), self.set()).is_some(),
            Payload::Commands(commands) => {
                let mut ids = HashSet::new();
                commands.iter().map(Command::encoded_len).sum::<usize>() <= MAX_BLOCK_BYTES
                    && commands.iter().all(|command| {
                        let id = command.id();
                        command.data.len() <= MAX_COMMAND_BYTES
                            && !self.committed_ids.contains(&id)
                            && ids.insert(id)
                            && self.validator.is_valid(&command.data)
                    })
            }
        }
    }

    fn on_vote(&mut self, vote: Vote, out: &mut Vec<Effect>) {
        if (vote.height, vote.epoch) != (self.height(), self.set().epoch)
            || !self.set().contains(&vote.voter)
            || vote.round.saturating_add(KEPT_ROUNDS) < self.round
            || self.knows_vote(&vote)
            || !vote.verify(self.cluster())
        {
            return;
        }
        if vote.voter == self.me && self.record.is_foreign(&vote) {
            self.stop(HaltReason::KeyUsedElsewhere, out);
            return;
        }
        if let Some(other) = self.insert_vote(vote) {
            self.report(
                (vote.voter, vote.round, Some(vote.kind)),
                Evidence::Votes(other, vote),
                out,
            );
        }
    }

    /// Whether this very vote was verified before. The signature must match
    /// too: a quorum is stored and passed on, so a bad signature in it would
    /// make it worthless to everyone else.
    fn knows_vote(&self, vote: &Vote) -> bool {
        let counted = self.rounds.get(&vote.round).and_then(|r| {
            match vote.kind {
                VoteKind::Prevote => &r.prevotes,
                VoteKind::Precommit => &r.precommits,
            }
            .get(&vote.voter)
        });
        let ahead = self.ahead.get(&vote.voter).and_then(|votes| {
            votes
                .iter()
                .find(|v| (v.round, v.kind) == (vote.round, vote.kind))
        });
        counted.or(ahead) == Some(vote)
    }

    /// Counts a verified vote. Returns the vote it contradicts, if any.
    fn insert_vote(&mut self, vote: Vote) -> Option<Vote> {
        if vote.round > self.round.saturating_add(1) {
            // Far-ahead votes only show that others moved on, so the latest
            // round of each voter is enough.
            let votes = self.ahead.entry(vote.voter).or_default();
            match votes.first().map(|v| v.round) {
                Some(round) if round > vote.round => return None,
                Some(round) if round < vote.round => votes.clear(),
                _ => {}
            }
            if let Some(other) = votes.iter().find(|v| v.kind == vote.kind) {
                return (other.block != vote.block).then_some(*other);
            }
            votes.push(vote);
            return None;
        }
        let quorum = self.set().quorum();
        let round = self.rounds.entry(vote.round).or_default();
        match round.tally(vote.kind).add(vote, quorum) {
            Added::Conflict(other) => Some(other),
            Added::New | Added::Known => None,
        }
    }

    /// Checks a full quorum of votes for one block at the current height.
    fn check_quorum(&self, votes: &[Vote]) -> Option<(VoteKind, u32, BlockId)> {
        let first = votes.first()?;
        let id = first.block?;
        let mut voters = BTreeSet::new();
        let ok = (self.set().quorum()..=self.set().len()).contains(&votes.len())
            && (first.height, first.epoch) == (self.height(), self.set().epoch)
            && votes.iter().all(|vote| {
                (vote.slot(), vote.epoch, vote.block) == (first.slot(), first.epoch, Some(id))
                    && self.set().contains(&vote.voter)
                    && voters.insert(vote.voter)
            })
            && votes
                .iter()
                .all(|vote| self.knows_vote(vote) || vote.verify(self.cluster()));
        ok.then_some((first.kind, first.round, id))
    }

    /// Takes in a complete quorum. Returns whether it is valid.
    fn on_quorum(&mut self, votes: Vec<Vote>, out: &mut Vec<Effect>) -> bool {
        let Some((kind, round, id)) = self.check_quorum(&votes) else {
            return false;
        };
        self.adopt_quorum(kind, round, id, votes, out)
    }

    /// Counts a verified quorum. Returns `false` if that stopped the engine.
    fn adopt_quorum(
        &mut self,
        kind: VoteKind,
        round: u32,
        id: BlockId,
        votes: Vec<Vote>,
        out: &mut Vec<Effect>,
    ) -> bool {
        if self.uses_key_elsewhere(&votes) {
            self.stop(HaltReason::KeyUsedElsewhere, out);
            return false;
        }
        let height = self.height();
        let tally = self.rounds.entry(round).or_default().tally(kind);
        if kind == VoteKind::Precommit && tally.quorum_block().is_some_and(|other| other != id) {
            self.stop(HaltReason::ConflictingDecision { height }, out);
            return false;
        }
        let conflicts: Vec<_> = votes
            .iter()
            .filter_map(|vote| {
                let other = tally.get(&vote.voter)?;
                (other.block != vote.block).then_some((*other, *vote))
            })
            .collect();
        tally.adopt(id, votes);
        for (other, vote) in conflicts {
            self.report(
                (vote.voter, round, Some(kind)),
                Evidence::Votes(other, vote),
                out,
            );
        }
        true
    }

    fn uses_key_elsewhere(&self, votes: &[Vote]) -> bool {
        votes
            .iter()
            .any(|vote| vote.voter == self.me && self.record.is_foreign(vote))
    }

    fn report(
        &mut self,
        slot: (ValidatorId, u32, Option<VoteKind>),
        evidence: Evidence,
        out: &mut Vec<Effect>,
    ) {
        // Round numbers come from the culprit, so cap the bookkeeping for each.
        let culprit = slot.0;
        let reports = self.reported.iter().filter(|(id, ..)| *id == culprit);
        if reports.count() < REPORTS_PER_VALIDATOR && self.reported.insert(slot) {
            out.push(Effect::Misbehavior(evidence));
        }
    }

    // ---- resending ----------------------------------------------------

    fn voter_bits(&self, tally: Option<&Tally>) -> u64 {
        tally.map_or(0, |tally| {
            tally
                .voters()
                .filter_map(|id| self.set().index(id))
                .fold(0, |bits, i| bits | 1 << i)
        })
    }

    fn status(&self) -> Status {
        let round = self.rounds.get(&self.round);
        let wanted_quorum = round.and_then(|r| r.proposal).and_then(|p| {
            let vr = p.valid_round?;
            let known = self
                .rounds
                .get(&vr)
                .is_some_and(|r| r.prevotes.quorum_block().is_some());
            (!known).then_some(vr)
        });
        Status {
            epoch: self.set().epoch,
            height: self.height(),
            round: self.round,
            has_proposal: round.is_some_and(|r| r.proposal.is_some()),
            prevotes: self.voter_bits(round.map(|r| &r.prevotes)),
            precommits: self.voter_bits(round.map(|r| &r.precommits)),
            valid_round: self.valid.as_ref().map(|v| v.round),
            has_prevote_quorum: round.is_some_and(|r| r.prevotes.quorum_block().is_some()),
            wanted_quorum,
            has_precommit_quorum: self.precommit_quorum().is_some(),
            pending: self.mempool.ids().take(MAX_ADVERTISED_COMMANDS).collect(),
            has_reconfigure: self.reconfigure.is_some(),
        }
    }

    fn precommit_quorum(&self) -> Option<&[Vote]> {
        self.rounds.values().find_map(|r| r.precommits.quorum())
    }

    /// Sends a peer what its status shows it lacks.
    fn on_status(&mut self, from: &NodeId, theirs: Status, out: &mut Vec<Effect>) {
        let height = self.height();
        let tick = self.tick;
        let Some(peer) = self.peers.get_mut(&from.0) else {
            return;
        };
        if peer.replies >= REPLIES_PER_TICK {
            return;
        }
        if theirs.height < height {
            // The peer reports every height it passes; do not send blocks again
            // that are probably still on their way.
            let recent = peer.served.is_some_and(|(h, t)| {
                (h..h + BLOCKS_PER_REPLY).contains(&theirs.height) && tick < t + 2
            });
            if !recent && theirs.height > 0 {
                peer.replies += 1;
                peer.served = Some((theirs.height, tick));
                out.push(Effect::ServeBlocks {
                    to: from.clone(),
                    from_height: theirs.height,
                });
            }
            return;
        }
        peer.replies += 1;
        let joined = peer.joined;
        let mut send = |message| {
            out.push(Effect::Send {
                to: from.clone(),
                message,
            })
        };
        if theirs.height > height || theirs.epoch != self.set().epoch {
            // Ask for the decided blocks right away.
            if theirs.height > height {
                send(Message::Status(self.status()));
            }
            return;
        }

        if theirs.pending.len() < MAX_ADVERTISED_COMMANDS {
            for command in self
                .mempool
                .settled(
                    MAX_ADVERTISED_COMMANDS,
                    (tick + 1).saturating_sub(COMMAND_RESEND_TICKS),
                    joined,
                )
                .filter(|(id, _)| !theirs.pending.contains(id))
                .map(|(_, command)| command)
                .take(COMMANDS_PER_REPLY)
            {
                send(Message::Command(command.clone()));
            }
        }
        if let (Some(change), false) = (&self.reconfigure, theirs.has_reconfigure) {
            send(Message::Reconfigure(change.clone()));
        }
        if let (Some(votes), false) = (self.precommit_quorum(), theirs.has_precommit_quorum) {
            send(Message::Quorum(votes.to_vec()));
        }
        if let Some(valid) = &self.valid {
            if theirs.valid_round.is_none_or(|round| round < valid.round) {
                send(Message::ValidBlock {
                    block: valid.block.clone(),
                    prevotes: valid.prevotes.clone(),
                });
            }
        }
        let prevote_quorum = |round: u32| self.rounds.get(&round).and_then(|r| r.prevotes.quorum());
        if let Some(votes) = theirs.wanted_quorum.and_then(prevote_quorum) {
            send(Message::Quorum(votes.to_vec()));
        }
        if theirs.round > self.round {
            return; // Our own status asks them for help.
        }
        if let (Some(votes), false) = (prevote_quorum(theirs.round), theirs.has_prevote_quorum) {
            send(Message::Quorum(votes.to_vec()));
        }
        let mut votes = Vec::new();
        if let Some(round) = self.rounds.get(&theirs.round) {
            if let (Some(header), false) = (round.proposal, theirs.has_proposal) {
                if let Some(block) = self.blocks.get(&header.block) {
                    send(Message::Proposal(Proposal {
                        header,
                        block: block.clone(),
                    }));
                }
            }
            for (tally, held) in [
                (&round.prevotes, theirs.prevotes),
                (&round.precommits, theirs.precommits),
            ] {
                votes.extend(tally.iter().copied().filter(|vote| {
                    self.set()
                        .index(&vote.voter)
                        .is_some_and(|i| held & 1 << i == 0)
                }));
            }
        }
        if theirs.round < self.round {
            // Show how this round was reached, so the peer can follow.
            votes.extend(self.entry.iter().copied());
            if let Some(round) = self.rounds.get(&self.round) {
                votes.extend(round.prevotes.iter().chain(round.precommits.iter()));
            }
        }
        votes.extend(self.ahead.values().flatten());
        if !votes.is_empty() {
            votes.truncate(MAX_VOTES_PER_MESSAGE);
            send(Message::Votes(votes));
        }
    }

    fn on_committed(&mut self, committed: CommittedBlock, out: &mut Vec<Effect>) {
        let id = committed.block.id(self.cluster());
        if committed.block.height != self.height() {
            return;
        }
        let Some((VoteKind::Precommit, round, decided)) = self.check_quorum(&committed.precommits)
        else {
            return;
        };
        if decided != id {
            return;
        }
        if !self.is_valid_block(&committed.block) {
            let height = self.height();
            self.stop(HaltReason::InvalidDecision { height }, out);
            return;
        }
        if self.adopt_quorum(VoteKind::Precommit, round, id, committed.precommits, out) {
            self.blocks.insert(id, committed.block);
        }
    }

    // ---- rules --------------------------------------------------------

    /// Applies rules until none fires.
    fn advance(&mut self, out: &mut Vec<Effect>) {
        while self.halted.is_none()
            && (self.try_decide(out)
                || self.try_skip_round(out)
                || self.try_activate(out)
                || self.try_propose(out)
                || self.try_prevote(out)
                || self.update_valid()
                || self.try_precommit(out))
        {}
        if self.halted.is_none() {
            self.arm_vote_timers(out);
        }
    }

    fn arm(&self, kind: TimerKind, out: &mut Vec<Effect>) {
        out.push(Effect::SetTimer {
            id: TimerId::Round {
                kind,
                height: self.height(),
                round: self.round,
            },
            after_ms: self.config.after(kind, self.round),
        });
    }

    fn arm_vote_timers(&mut self, out: &mut Vec<Effect>) {
        let quorum = self.set().quorum();
        let step = self.step;
        let Some(round) = self.rounds.get_mut(&self.round) else {
            return;
        };
        let prevote =
            step == Step::Prevote && !round.prevote_timer && round.prevotes.len() >= quorum;
        let precommit = !round.precommit_timer && round.precommits.len() >= quorum;
        round.prevote_timer |= prevote;
        round.precommit_timer |= precommit;
        if prevote {
            self.arm(TimerKind::Prevote, out);
        }
        if precommit {
            self.arm(TimerKind::Precommit, out);
        }
    }

    /// Decides a block with a precommit quorum in any round.
    fn try_decide(&mut self, out: &mut Vec<Effect>) -> bool {
        let mut decision: Option<(BlockId, Vec<Vote>)> = None;
        for round in self.rounds.values() {
            let (Some(id), Some(votes)) =
                (round.precommits.quorum_block(), round.precommits.quorum())
            else {
                continue;
            };
            let height = self.height();
            if decision.as_ref().is_some_and(|(other, _)| *other != id) {
                self.stop(HaltReason::ConflictingDecision { height }, out);
                return false;
            }
            if round.proposal.is_some_and(|p| p.block == id)
                && !round.proposal_valid
                && !self.blocks.contains_key(&id)
                // A bad `valid_round` makes the proposal invalid, not the block.
                && round.proposal.is_some_and(|p| p.valid_round.is_none())
            {
                self.stop(HaltReason::InvalidDecision { height }, out);
                return false;
            }
            decision = Some((id, votes.to_vec()));
        }
        let Some((id, precommits)) = decision else {
            return false;
        };
        let Some(block) = self.blocks.get(&id).cloned() else {
            return false;
        };
        let Some(tip) = self.tip.extend(&block) else {
            self.stop(
                HaltReason::Internal("decided block does not extend the chain"),
                out,
            );
            return false;
        };
        for command in block.commands() {
            let id = command.id();
            self.committed_ids.insert(id);
            self.mempool.remove(&id);
        }
        let stored = StoredBlock {
            first_sequence: self.tip.next_sequence,
            committed: CommittedBlock { block, precommits },
        };
        self.record = SafetyRecord::new(tip.cluster, tip.validators.epoch, tip.height + 1);
        out.push(Effect::Persist(Box::new(PersistRecord {
            safety: self.record.clone(),
            decided: Some((stored, tip.clone())),
        })));
        out.push(Effect::Decided { height: tip.height });
        self.tip = tip;
        self.begin_height(out);
        true
    }

    fn begin_height(&mut self, out: &mut Vec<Effect>) {
        self.round = 0;
        self.step = Step::Propose;
        self.active = false;
        self.valid = None;
        self.entry.clear();
        self.rounds.clear();
        self.ahead.clear();
        self.blocks.clear();
        self.reported.clear();
        if let Some(change) = &self.reconfigure {
            if change.next_set(self.cluster(), self.set()).is_none() {
                self.reconfigure = None;
            }
        }
        let early: Vec<_> = self
            .peers
            .values_mut()
            .flat_map(|peer| peer.early.drain(..))
            .collect();
        for message in early {
            match message {
                Message::Proposal(proposal) => self.on_proposal(proposal, out),
                Message::Votes(votes) => {
                    for vote in votes {
                        self.on_vote(vote, out);
                    }
                }
                _ => {}
            }
        }
    }

    /// Voters seen in rounds after the current one, with their latest round.
    fn voters_ahead(&self) -> BTreeMap<ValidatorId, u32> {
        let mut latest = BTreeMap::new();
        let mut see = |voter: ValidatorId, round: u32| {
            let entry = latest.entry(voter).or_insert(round);
            *entry = round.max(*entry);
        };
        for (&number, round) in self.rounds.range(self.round.saturating_add(1)..) {
            if number <= self.round {
                continue; // The very last round has no successor.
            }
            for voter in round.prevotes.voters().chain(round.precommits.voters()) {
                see(*voter, number);
            }
        }
        for vote in self.ahead.values().flatten() {
            see(vote.voter, vote.round);
        }
        latest
    }

    /// Follows once `f + 1` validators, so at least one correct one, are in a
    /// later round.
    fn try_skip_round(&mut self, out: &mut Vec<Effect>) -> bool {
        let latest = self.voters_ahead();
        let mut numbers: Vec<_> = latest.into_values().collect();
        numbers.sort_unstable_by(|a, b| b.cmp(a));
        let Some(&target) = numbers.get(self.set().max_faults()) else {
            return false;
        };
        let entry = self
            .rounds
            .range(target..)
            .flat_map(|(_, r)| r.prevotes.iter().chain(r.precommits.iter()))
            .chain(self.ahead.values().flatten())
            .filter(|vote| vote.round >= target)
            .map(|vote| (vote.voter, *vote))
            .collect::<BTreeMap<_, _>>()
            .into_values()
            .collect();
        self.start_round(target, entry, out);
        true
    }

    fn start_round(&mut self, round: u32, entry: Vec<Vote>, out: &mut Vec<Effect>) {
        self.round = round;
        self.step = Step::Propose;
        self.active = true;
        self.entry = entry;

        let ahead = std::mem::take(&mut self.ahead);
        for vote in ahead.into_values().flatten() {
            self.insert_vote(vote);
        }
        let oldest = round.saturating_sub(KEPT_ROUNDS);
        let valid_round = self.valid.as_ref().map(|v| v.round);
        // A commit quorum without a body must survive until the body comes.
        self.rounds.retain(|number, state| {
            *number >= oldest
                || Some(*number) == valid_round
                || state.precommits.quorum_block().is_some()
        });
        let mut wanted: HashSet<_> = self
            .rounds
            .values()
            .flat_map(|r| {
                [
                    r.proposal.map(|p| p.block),
                    r.prevotes.quorum_block(),
                    r.precommits.quorum_block(),
                ]
            })
            .flatten()
            .collect();
        wanted.extend(self.record.locked.as_ref().map(|lock| lock.id));
        self.blocks.retain(|id, _| wanted.contains(id));
        self.arm(TimerKind::Propose, out);
    }

    /// Starts an idle height when there is something to decide, the proposer
    /// asks for it, or a correct validator already works on it.
    fn try_activate(&mut self, out: &mut Vec<Effect>) -> bool {
        if self.active {
            return false;
        }
        let proposed = self.rounds.get(&0).is_some_and(|r| r.proposal.is_some());
        let voters: BTreeSet<_> = self
            .rounds
            .values()
            .flat_map(|r| r.prevotes.voters().chain(r.precommits.voters()))
            .chain(self.ahead.keys())
            .collect();
        if self.mempool.is_empty()
            && self.reconfigure.is_none()
            && !proposed
            && voters.len() <= self.set().max_faults()
        {
            return false;
        }
        self.active = true;
        self.arm(TimerKind::Propose, out);
        true
    }

    fn try_propose(&mut self, out: &mut Vec<Effect>) -> bool {
        let proposed = self.record.round == self.round && self.record.proposal.is_some();
        if !self.active
            || self.step != Step::Propose
            || proposed
            || self.set().proposer(self.height(), self.round) != self.me
        {
            return false;
        }
        let (block, valid_round) = match &self.valid {
            Some(valid) if valid.round >= self.round => return false,
            Some(valid) => (valid.block.clone(), Some(valid.round)),
            None => (self.build_block(), None),
        };
        self.record.enter_round(self.round, &self.entry);
        if let Err(rule) = self
            .record
            .authorize(self.height(), self.round, Intent::Proposal)
        {
            self.stop(HaltReason::Internal(rule), out);
            return false;
        }
        let proposal =
            Proposal::sign_unchecked(self.cluster(), &self.key, self.round, valid_round, block);
        self.record.proposal = Some(proposal.clone());
        self.persist(out);
        let state = self.rounds.entry(self.round).or_default();
        state.proposal = Some(proposal.header);
        state.proposal_valid = true;
        self.blocks
            .insert(proposal.header.block, proposal.block.clone());
        out.push(Effect::Broadcast(Message::Proposal(proposal)));
        true
    }

    fn build_block(&self) -> Block {
        let payload = match &self.reconfigure {
            Some(change) => Payload::Reconfigure(change.clone()),
            None => {
                let mut size = 0;
                Payload::Commands(
                    self.mempool
                        .iter()
                        .map(|(_, command)| command)
                        .take_while(|command| {
                            size += command.encoded_len();
                            size <= MAX_BLOCK_BYTES
                        })
                        .cloned()
                        .collect(),
                )
            }
        };
        Block {
            height: self.height(),
            epoch: self.set().epoch,
            parent: self.tip.block,
            payload,
        }
    }

    fn try_prevote(&mut self, out: &mut Vec<Effect>) -> bool {
        if !self.active || self.step != Step::Propose {
            return false;
        }
        let Some(round) = self.rounds.get(&self.round) else {
            return false;
        };
        let Some(proposal) = round.proposal else {
            return false;
        };
        let id = proposal.block;
        if !round.proposal_valid {
            self.prevote(None, None, out);
            return true;
        }
        let lock = self.record.locked.as_ref();
        let same = lock.is_none_or(|lock| lock.id == id);
        let accept = match proposal.valid_round {
            None => same,
            Some(vr) => {
                let quorum = self.rounds.get(&vr).and_then(|r| r.prevotes.quorum_block());
                if quorum != Some(id) {
                    return false; // Wait for the quorum or the timeout.
                }
                same || lock.is_some_and(|lock| lock.round <= vr)
            }
        };
        self.prevote(accept.then_some(id), proposal.valid_round, out);
        true
    }

    /// Remembers the latest block with a prevote quorum.
    fn update_valid(&mut self) -> bool {
        let current = self.valid.as_ref().map(|v| v.round);
        let newer = self
            .rounds
            .range(..=self.round)
            .rev()
            .take_while(|(round, _)| Some(**round) > current)
            .find_map(|(round, state)| {
                let block = self.blocks.get(&state.prevotes.quorum_block()?)?;
                Some(ValidBlock {
                    round: *round,
                    block: block.clone(),
                    prevotes: state.prevotes.quorum()?.to_vec(),
                })
            });
        let found = newer.is_some();
        if found {
            self.valid = newer;
        }
        found
    }

    fn try_precommit(&mut self, out: &mut Vec<Effect>) -> bool {
        if self.step != Step::Prevote {
            return false;
        }
        let Some(round) = self.rounds.get(&self.round) else {
            return false;
        };
        if let Some(id) = round.prevotes.quorum_block() {
            if self.blocks.contains_key(&id) {
                self.precommit(Some(id), out);
                return true;
            }
            return false;
        }
        if round.prevotes.nil_votes() >= self.set().quorum() {
            self.precommit(None, out);
            return true;
        }
        false
    }

    // ---- signing ------------------------------------------------------

    fn persist(&self, out: &mut Vec<Effect>) {
        out.push(Effect::Persist(Box::new(PersistRecord {
            safety: self.record.clone(),
            decided: None,
        })));
    }

    fn prevote(
        &mut self,
        block: Option<BlockId>,
        quorum_round: Option<u32>,
        out: &mut Vec<Effect>,
    ) {
        self.step = Step::Prevote;
        let intent = Intent::Prevote {
            block,
            quorum_round,
        };
        self.cast(VoteKind::Prevote, block, intent, out);
    }

    fn precommit(&mut self, block: Option<BlockId>, out: &mut Vec<Effect>) {
        self.step = Step::Precommit;
        self.cast(VoteKind::Precommit, block, Intent::Precommit { block }, out);
    }

    /// Signs one vote: check, record, persist, send. In that order.
    fn cast(
        &mut self,
        kind: VoteKind,
        block: Option<BlockId>,
        intent: Intent,
        out: &mut Vec<Effect>,
    ) {
        if !self.set().contains(&self.me) {
            return; // A learner follows along without voting.
        }
        self.record.enter_round(self.round, &self.entry);
        if let (VoteKind::Precommit, Some(id)) = (kind, block) {
            self.record.locked = self.blocks.get(&id).map(|block| Lock {
                round: self.round,
                id,
                block: block.clone(),
            });
        }
        self.record.valid = self.valid.clone();
        if let Err(rule) = self.record.authorize(self.height(), self.round, intent) {
            self.stop(HaltReason::Internal(rule), out);
            return;
        }
        let position = (self.set().epoch, self.height(), self.round);
        let vote = Vote::sign_unchecked(self.cluster(), &self.key, kind, position, block);
        match kind {
            VoteKind::Prevote => self.record.prevote = Some(vote),
            VoteKind::Precommit => self.record.precommit = Some(vote),
        }
        self.persist(out);
        self.insert_vote(vote);
        out.push(Effect::Broadcast(Message::Votes(vec![vote])));
    }
}
