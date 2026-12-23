//! The record that keeps a validator from contradicting itself.
//!
//! Every signature that counts towards agreement goes through
//! [`SafetyRecord::authorize`], and the updated record must be durable before
//! the signature leaves the node. The checks repeat what the voting rules
//! already guarantee, so a bug in the rules stops the node instead of
//! producing a contradictory vote.

use super::crypto::{BlockId, ClusterId};
use super::types::{Block, Proposal, Vote, VoteKind};
use serde::{Deserialize, Serialize};

/// The latest block known to have a prevote quorum.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct ValidBlock {
    pub round: u32,
    pub block: Block,
    pub prevotes: Vec<Vote>,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct Lock {
    pub round: u32,
    pub id: BlockId,
    pub block: Block,
}

/// Everything this validator signed in its latest round, and why.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct SafetyRecord {
    pub cluster: ClusterId,
    pub epoch: u64,
    pub height: u64,
    pub round: u32,
    pub proposal: Option<Proposal>,
    pub prevote: Option<Vote>,
    pub precommit: Option<Vote>,
    pub locked: Option<Lock>,
    pub valid: Option<ValidBlock>,
    /// The votes that justified entering `round`. Without them, a cluster
    /// that restarts as a whole can no longer bring slower nodes to it.
    pub entry: Vec<Vote>,
}

/// What a validator is about to sign.
#[derive(Debug, Clone, Copy)]
pub enum Intent {
    Proposal,
    Prevote {
        block: Option<BlockId>,
        /// The round of a verified prevote quorum for `block`, if the
        /// proposal named one.
        quorum_round: Option<u32>,
    },
    Precommit {
        block: Option<BlockId>,
    },
}

impl SafetyRecord {
    pub fn new(cluster: ClusterId, epoch: u64, height: u64) -> Self {
        Self {
            cluster,
            epoch,
            height,
            round: 0,
            proposal: None,
            prevote: None,
            precommit: None,
            locked: None,
            valid: None,
            entry: Vec::new(),
        }
    }

    /// Whether anything was signed at this height.
    pub fn has_signed(&self) -> bool {
        self.round > 0
            || self.proposal.is_some()
            || self.prevote.is_some()
            || self.precommit.is_some()
    }

    pub fn vote(&self, kind: VoteKind) -> Option<&Vote> {
        match kind {
            VoteKind::Prevote => self.prevote.as_ref(),
            VoteKind::Precommit => self.precommit.as_ref(),
        }
    }

    /// Moves to a later round, forgetting the signatures of the old one.
    /// They can never be requested again, because rounds only grow.
    pub fn enter_round(&mut self, round: u32, entry: &[Vote]) {
        if round > self.round {
            self.round = round;
            self.proposal = None;
            self.prevote = None;
            self.precommit = None;
            self.entry = entry.to_vec();
        }
    }

    /// Whether signing `intent` now cannot contradict an earlier signature.
    pub fn authorize(&self, height: u64, round: u32, intent: Intent) -> Result<(), &'static str> {
        if (height, round) != (self.height, self.round) {
            return Err("signing outside the recorded height and round");
        }
        match intent {
            Intent::Proposal => {
                if self.proposal.is_some() || self.prevote.is_some() || self.precommit.is_some() {
                    return Err("a second proposal in one round");
                }
            }
            Intent::Prevote {
                block,
                quorum_round,
            } => {
                if self.prevote.is_some() || self.precommit.is_some() {
                    return Err("a second prevote in one round");
                }
                if let (Some(id), Some(lock)) = (block, &self.locked) {
                    let released = quorum_round.is_some_and(|r| lock.round <= r && r < round);
                    if id != lock.id && !released {
                        return Err("a prevote against the lock");
                    }
                }
            }
            Intent::Precommit { block } => {
                if self.precommit.is_some() {
                    return Err("a second precommit in one round");
                }
                if self.prevote.is_none() {
                    return Err("a precommit without a prevote");
                }
                let locked_here = self
                    .locked
                    .as_ref()
                    .is_some_and(|lock| lock.round == round && Some(lock.id) == block);
                if block.is_some() && !locked_here {
                    return Err("a precommit without a lock");
                }
            }
        }
        Ok(())
    }

    /// Whether `vote`, signed with this validator's key, is one this record
    /// does not know although it should. That means the key is used elsewhere
    /// or the storage went back in time, so the validator must stop.
    pub fn is_foreign(&self, vote: &Vote) -> bool {
        if vote.height != self.height || vote.round != self.round {
            return (vote.height, vote.round) > (self.height, self.round);
        }
        self.vote(vote.kind).map(|own| own.block) != Some(vote.block)
    }

    /// Structural checks after loading. Signatures were checked when the
    /// record was written and the store protects the bytes.
    pub fn is_consistent(&self) -> bool {
        let at_height = |block: &Block| (block.height, block.epoch) == (self.height, self.epoch);
        let own = |vote: &Option<Vote>, kind| {
            vote.as_ref().is_none_or(|v| {
                v.slot() == (self.height, self.round, kind) && v.epoch == self.epoch
            })
        };
        let lock_ok = self.locked.as_ref().is_none_or(|lock| {
            at_height(&lock.block)
                && lock.block.id(&self.cluster) == lock.id
                && lock.round <= self.round
                && self.valid.as_ref().is_some_and(|valid| {
                    valid.round > lock.round
                        || (valid.round == lock.round && valid.block.id(&self.cluster) == lock.id)
                })
        });
        let valid_ok = self
            .valid
            .as_ref()
            .is_none_or(|valid| at_height(&valid.block) && valid.round <= self.round);
        let proposal_ok = self.proposal.as_ref().is_none_or(|p| {
            at_height(&p.block)
                && p.header.round == self.round
                && p.header.block == p.block.id(&self.cluster)
        });
        let precommit_ok = self
            .precommit
            .as_ref()
            .and_then(|v| v.block)
            .is_none_or(|id| {
                self.locked
                    .as_ref()
                    .is_some_and(|lock| lock.id == id && lock.round == self.round)
            });
        own(&self.prevote, VoteKind::Prevote)
            && own(&self.precommit, VoteKind::Precommit)
            && (self.precommit.is_none() || self.prevote.is_some())
            && lock_ok
            && valid_ok
            && proposal_ok
            && precommit_ok
    }
}
