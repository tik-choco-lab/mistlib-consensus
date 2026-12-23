//! Counting the votes of one round and kind.

use super::crypto::{BlockId, ValidatorId};
use super::types::Vote;
use std::collections::BTreeMap;

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Added {
    New,
    Known,
    /// The voter already voted differently; the earlier vote stays counted.
    Conflict(Vote),
}

/// Verified votes, one per voter, plus at most one complete quorum.
///
/// The quorum is kept apart because it may contain votes that contradict the
/// ones seen first. Counting only first votes would let a double voter hide
/// a quorum that other validators acted on.
#[derive(Debug, Clone, Default, PartialEq, Eq, Hash)]
pub(crate) struct Tally {
    votes: BTreeMap<ValidatorId, Vote>,
    quorum: Option<(BlockId, Vec<Vote>)>,
}

impl Tally {
    pub fn add(&mut self, vote: Vote, quorum: usize) -> Added {
        if let Some(known) = self.votes.get(&vote.voter) {
            return if known.block == vote.block {
                Added::Known
            } else {
                Added::Conflict(*known)
            };
        }
        self.votes.insert(vote.voter, vote);
        if let (Some(id), None) = (vote.block, &self.quorum) {
            let matching = self.votes.values().filter(|v| v.block == Some(id));
            if matching.clone().count() >= quorum {
                self.quorum = Some((id, matching.copied().collect()));
            }
        }
        Added::New
    }

    /// Takes a complete, verified quorum. The first one stays.
    pub fn adopt(&mut self, id: BlockId, votes: Vec<Vote>) {
        for vote in &votes {
            self.votes.entry(vote.voter).or_insert(*vote);
        }
        if self.quorum.is_none() {
            self.quorum = Some((id, votes));
        }
    }

    pub fn get(&self, voter: &ValidatorId) -> Option<&Vote> {
        self.votes.get(voter)
    }

    /// Distinct voters seen, whatever they voted for.
    pub fn len(&self) -> usize {
        self.votes.len()
    }

    pub fn voters(&self) -> impl Iterator<Item = &ValidatorId> {
        self.votes.keys()
    }

    pub fn iter(&self) -> impl Iterator<Item = &Vote> {
        self.votes.values()
    }

    pub fn all(&self) -> Vec<Vote> {
        self.votes.values().copied().collect()
    }

    pub fn nil_votes(&self) -> usize {
        self.votes.values().filter(|v| v.block.is_none()).count()
    }

    pub fn quorum_block(&self) -> Option<BlockId> {
        self.quorum.as_ref().map(|(id, _)| *id)
    }

    pub fn quorum(&self) -> Option<&[Vote]> {
        self.quorum.as_ref().map(|(_, votes)| &votes[..])
    }
}
