//! Blocks, votes, validator sets and the wire format.

use super::crypto::{BlockId, ClusterId, CommandId, Hasher, Signature, ValidatorId, ValidatorKey};
use bincode::Options;
use serde::{Deserialize, Serialize};
use std::collections::BTreeSet;

/// Bytes of commands (or of a membership change) one block may carry.
///
/// This and the other limits below decide which blocks are valid, so every
/// node of a cluster must agree on them. They are constants for that reason.
pub const MAX_BLOCK_BYTES: usize = 256 * 1024;
/// Bytes one command may carry.
pub const MAX_COMMAND_BYTES: usize = 64 * 1024;
/// Fewer validators than this tolerate no Byzantine fault at all.
pub const MIN_VALIDATORS: usize = 4;
/// Voters are reported as a 64-bit set in [`Status`].
pub const MAX_VALIDATORS: usize = 64;
/// Upper bound on one encoded message accepted from the network.
pub const MAX_WIRE_BYTES: usize = 1024 * 1024;
/// Votes accepted in one message.
pub const MAX_VOTES_PER_MESSAGE: usize = 8 * MAX_VALIDATORS;
/// Pending command IDs advertised in one [`Status`].
pub const MAX_ADVERTISED_COMMANDS: usize = 64;

const WIRE_MAGIC: [u8; 4] = *b"MBFT";
const WIRE_VERSION: u16 = 1;

/// The validators that vote in one epoch, sorted by ID.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct ValidatorSet {
    pub epoch: u64,
    validators: Vec<ValidatorId>,
}

/// Why a validator set was refused.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum MembershipError {
    #[error("a BFT cluster needs {MIN_VALIDATORS} to {MAX_VALIDATORS} validators, got {0}. Next step: Check the validator list on every peer.")]
    Size(usize),
    #[error("duplicate validator {0}. Next step: Check the validator list for repeated IDs.")]
    Duplicate(ValidatorId),
    #[error("the change does not fit the current validator set. Next step: Check the current validators and build the change again.")]
    DoesNotApply,
    #[error("the node stopped and no longer signs anything. Next step: Check the node's status for the reason.")]
    Halted,
}

impl ValidatorSet {
    pub(crate) fn new(
        epoch: u64,
        mut validators: Vec<ValidatorId>,
    ) -> Result<Self, MembershipError> {
        validators.sort_unstable();
        if let Some(pair) = validators.windows(2).find(|w| w[0] == w[1]) {
            return Err(MembershipError::Duplicate(pair[0]));
        }
        if !(MIN_VALIDATORS..=MAX_VALIDATORS).contains(&validators.len()) {
            return Err(MembershipError::Size(validators.len()));
        }
        Ok(Self { epoch, validators })
    }

    pub fn validators(&self) -> &[ValidatorId] {
        &self.validators
    }

    pub fn len(&self) -> usize {
        self.validators.len()
    }

    pub fn is_empty(&self) -> bool {
        self.validators.is_empty()
    }

    pub fn contains(&self, id: &ValidatorId) -> bool {
        self.index(id).is_some()
    }

    pub(crate) fn index(&self, id: &ValidatorId) -> Option<usize> {
        self.validators.binary_search(id).ok()
    }

    /// Byzantine validators tolerated: `f = floor((n - 1) / 3)`.
    pub fn max_faults(&self) -> usize {
        (self.len() - 1) / 3
    }

    /// Votes needed for a decision: `n - f`. Two quorums always share a
    /// correct validator, which `2f + 1` does not give for every `n`.
    pub fn quorum(&self) -> usize {
        self.len() - self.max_faults()
    }

    /// The validator that proposes at this height and round.
    pub fn proposer(&self, height: u64, round: u32) -> ValidatorId {
        let n = self.len() as u64;
        self.validators[((height % n + u64::from(round) % n) % n) as usize]
    }

    fn apply(&self, change: &MembershipChange) -> Result<Self, MembershipError> {
        let mut next: BTreeSet<_> = self.validators.iter().copied().collect();
        let (removed, added) = change.parts();
        if removed.is_some_and(|id| !next.remove(id)) || added.is_some_and(|id| !next.insert(*id)) {
            return Err(MembershipError::DoesNotApply);
        }
        let epoch = self
            .epoch
            .checked_add(1)
            .ok_or(MembershipError::DoesNotApply)?;
        Self::new(epoch, next.into_iter().collect())
    }
}

/// What every node of a cluster must agree on before it starts.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Genesis {
    pub(crate) cluster: ClusterId,
    pub(crate) validators: ValidatorSet,
}

impl Genesis {
    /// `name` tells clusters with the same validators apart. A cluster that
    /// is rebuilt after losing its quorum needs a new name.
    pub fn new(name: &str, validators: Vec<ValidatorId>) -> Result<Self, MembershipError> {
        let validators = ValidatorSet::new(0, validators)?;
        let mut hasher = Hasher::new("genesis").bytes(name.as_bytes());
        for id in validators.validators() {
            hasher = hasher.hash(&id.0);
        }
        Ok(Self {
            cluster: ClusterId(hasher.finish()),
            validators,
        })
    }

    pub fn cluster(&self) -> ClusterId {
        self.cluster
    }

    pub fn validators(&self) -> &ValidatorSet {
        &self.validators
    }

    /// Stands in for the parent of the first block.
    pub(crate) fn root(&self) -> BlockId {
        BlockId(self.cluster.0)
    }
}

/// An application command. The ID covers the nonce and the bytes, so nobody
/// can occupy another command's ID, and a retry with the same nonce is
/// recognized as the same command.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct Command {
    pub nonce: [u8; 16],
    pub data: Vec<u8>,
}

impl Command {
    /// Wraps `data` with a fresh random nonce.
    pub fn new(data: Vec<u8>) -> Self {
        let mut nonce = [0; 16];
        rand::RngCore::fill_bytes(&mut rand::rngs::OsRng, &mut nonce);
        Self { nonce, data }
    }

    pub fn id(&self) -> CommandId {
        CommandId(
            Hasher::new("command")
                .bytes(&self.nonce)
                .bytes(&self.data)
                .finish(),
        )
    }

    pub(crate) fn encoded_len(&self) -> usize {
        self.nonce.len() + 8 + self.data.len()
    }
}

/// One step between two validator sets. Only one validator changes at a time.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum MembershipChange {
    Add(ValidatorId),
    Remove(ValidatorId),
    /// Swaps in a new key, for example after a device lost its storage.
    Replace {
        old: ValidatorId,
        new: ValidatorId,
    },
}

impl MembershipChange {
    fn parts(&self) -> (Option<&ValidatorId>, Option<&ValidatorId>) {
        match self {
            Self::Add(new) => (None, Some(new)),
            Self::Remove(old) => (Some(old), None),
            Self::Replace { old, new } => (Some(old), Some(new)),
        }
    }
}

/// One validator's consent to a [`MembershipChange`], or the joining
/// validator's proof that it holds its key.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct Approval {
    pub signer: ValidatorId,
    pub signature: Signature,
}

/// A membership change with the approvals that make it valid: `n - f` of the
/// current validators, plus the joining validator itself.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct Reconfigure {
    /// The epoch the change starts from. Approvals expire with it.
    pub epoch: u64,
    pub change: MembershipChange,
    pub approvals: Vec<Approval>,
}

impl Reconfigure {
    fn digest(cluster: &ClusterId, next: &ValidatorSet) -> [u8; 32] {
        next.validators()
            .iter()
            .fold(
                Hasher::new("membership").hash(&cluster.0).u64(next.epoch),
                |hasher, id| hasher.hash(&id.0),
            )
            .finish()
    }

    /// Signs `change` on top of `current`.
    pub(crate) fn approve(
        cluster: &ClusterId,
        current: &ValidatorSet,
        change: &MembershipChange,
        key: &ValidatorKey,
    ) -> Result<Approval, MembershipError> {
        let next = current.apply(change)?;
        Ok(Approval {
            signer: key.id(),
            signature: key.sign(&Self::digest(cluster, &next)),
        })
    }

    /// The validator set after this change, or `None` if it is not valid on
    /// top of `current`.
    pub(crate) fn next_set(
        &self,
        cluster: &ClusterId,
        current: &ValidatorSet,
    ) -> Option<ValidatorSet> {
        if self.epoch != current.epoch || self.approvals.len() > current.len() + 1 {
            return None;
        }
        let next = current.apply(&self.change).ok()?;
        let digest = Self::digest(cluster, &next);
        let (_, added) = self.change.parts();
        let mut signers = BTreeSet::new();
        for approval in &self.approvals {
            if !signers.insert(approval.signer)
                || !(current.contains(&approval.signer) || added == Some(&approval.signer))
                || !approval.signer.verify(&digest, &approval.signature)
            {
                return None;
            }
        }
        let consents = signers.iter().filter(|id| current.contains(id)).count();
        let joined = added.is_none_or(|id| signers.contains(id));
        (consents >= current.quorum() && joined).then_some(next)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum Payload {
    Commands(Vec<Command>),
    /// A membership change always travels alone.
    Reconfigure(Reconfigure),
}

#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct Block {
    pub height: u64,
    pub epoch: u64,
    /// The block decided at the height before. Its certificate is stored and
    /// sent separately, never inside the next proposal.
    pub parent: BlockId,
    pub payload: Payload,
}

impl Block {
    pub fn id(&self, cluster: &ClusterId) -> BlockId {
        let hasher = Hasher::new("block")
            .hash(&cluster.0)
            .u64(self.height)
            .u64(self.epoch)
            .hash(&self.parent.0);
        let hasher = match &self.payload {
            Payload::Commands(commands) => commands.iter().fold(
                hasher.u64(0).u64(commands.len() as u64),
                |hasher, command| hasher.hash(&command.id().0),
            ),
            Payload::Reconfigure(change) => {
                let bytes = bincode::serialize(change).expect("plain data always serializes");
                hasher.u64(1).bytes(&bytes)
            }
        };
        BlockId(hasher.finish())
    }

    pub fn commands(&self) -> &[Command] {
        match &self.payload {
            Payload::Commands(commands) => commands,
            Payload::Reconfigure(_) => &[],
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub enum VoteKind {
    Prevote,
    Precommit,
}

/// A signed vote. `block: None` is a vote for nil.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct Vote {
    pub kind: VoteKind,
    pub epoch: u64,
    pub height: u64,
    pub round: u32,
    pub block: Option<BlockId>,
    pub voter: ValidatorId,
    pub signature: Signature,
}

impl Vote {
    fn digest(&self, cluster: &ClusterId) -> [u8; 32] {
        Hasher::new("vote")
            .hash(&cluster.0)
            .u64(self.epoch)
            .u64(self.kind as u64)
            .u64(self.height)
            .u64(u64::from(self.round))
            .option(self.block.as_ref().map(|id| &id.0[..]))
            .finish()
    }

    /// Signs a vote without consulting any safety record. The engine never
    /// calls this directly; it exists so tests can play faulty validators.
    pub fn sign_unchecked(
        cluster: &ClusterId,
        key: &ValidatorKey,
        kind: VoteKind,
        (epoch, height, round): (u64, u64, u32),
        block: Option<BlockId>,
    ) -> Self {
        let mut vote = Self {
            kind,
            epoch,
            height,
            round,
            block,
            voter: key.id(),
            signature: key.sign(&[0; 32]),
        };
        vote.signature = key.sign(&vote.digest(cluster));
        vote
    }

    pub fn verify(&self, cluster: &ClusterId) -> bool {
        self.voter.verify(&self.digest(cluster), &self.signature)
    }

    pub(crate) fn slot(&self) -> (u64, u32, VoteKind) {
        (self.height, self.round, self.kind)
    }
}

/// The signed part of a proposal.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct ProposalHeader {
    pub epoch: u64,
    pub height: u64,
    pub round: u32,
    /// The round whose prevote quorum justifies proposing this block again.
    pub valid_round: Option<u32>,
    pub block: BlockId,
    pub proposer: ValidatorId,
    pub signature: Signature,
}

impl ProposalHeader {
    fn digest(&self, cluster: &ClusterId) -> [u8; 32] {
        Hasher::new("proposal")
            .hash(&cluster.0)
            .u64(self.epoch)
            .u64(self.height)
            .u64(u64::from(self.round))
            .option(
                self.valid_round
                    .map(u32::to_le_bytes)
                    .as_ref()
                    .map(|r| &r[..]),
            )
            .hash(&self.block.0)
            .finish()
    }

    pub fn verify(&self, cluster: &ClusterId) -> bool {
        self.proposer.verify(&self.digest(cluster), &self.signature)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct Proposal {
    pub header: ProposalHeader,
    pub block: Block,
}

impl Proposal {
    /// Signs a proposal without consulting any safety record; see
    /// [`Vote::sign_unchecked`].
    pub fn sign_unchecked(
        cluster: &ClusterId,
        key: &ValidatorKey,
        round: u32,
        valid_round: Option<u32>,
        block: Block,
    ) -> Self {
        let mut header = ProposalHeader {
            epoch: block.epoch,
            height: block.height,
            round,
            valid_round,
            block: block.id(cluster),
            proposer: key.id(),
            signature: key.sign(&[0; 32]),
        };
        header.signature = key.sign(&header.digest(cluster));
        Self { header, block }
    }
}

/// A decided block with the precommit quorum that decided it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CommittedBlock {
    pub block: Block,
    pub precommits: Vec<Vote>,
}

/// Two conflicting messages signed by the same validator. Anyone can check
/// it. The library reports evidence and never removes a validator by itself.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Evidence {
    Votes(Vote, Vote),
    Proposals(ProposalHeader, ProposalHeader),
}

impl Evidence {
    pub fn culprit(&self) -> ValidatorId {
        match self {
            Self::Votes(vote, _) => vote.voter,
            Self::Proposals(header, _) => header.proposer,
        }
    }

    pub fn verify(&self, cluster: &ClusterId) -> bool {
        match self {
            Self::Votes(a, b) => {
                a.voter == b.voter
                    && a.epoch == b.epoch
                    && a.slot() == b.slot()
                    && a.block != b.block
                    && a.verify(cluster)
                    && b.verify(cluster)
            }
            Self::Proposals(a, b) => {
                a.proposer == b.proposer
                    && (a.epoch, a.height, a.round) == (b.epoch, b.height, b.round)
                    && (a.block, a.valid_round) != (b.block, b.valid_round)
                    && a.verify(cluster)
                    && b.verify(cluster)
            }
        }
    }
}

/// What a node has and lacks at its current height. Unsigned: it only decides
/// what to resend, never how to vote.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Status {
    pub epoch: u64,
    pub height: u64,
    pub round: u32,
    pub has_proposal: bool,
    /// Voters of the current round, as bits in validator order.
    pub prevotes: u64,
    pub precommits: u64,
    /// Latest round with a known prevote quorum and block body.
    pub valid_round: Option<u32>,
    /// Whether the prevote quorum of the current round is known.
    pub has_prevote_quorum: bool,
    /// A round whose prevote quorum is needed to check the current proposal.
    pub wanted_quorum: Option<u32>,
    /// A precommit quorum is known but the block body is not.
    pub has_precommit_quorum: bool,
    pub pending: Vec<CommandId>,
    pub has_reconfigure: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum Message {
    Command(Command),
    Reconfigure(Reconfigure),
    Proposal(Proposal),
    Votes(Vec<Vote>),
    /// A complete quorum for one block, accepted as a unit even if the
    /// receiver first saw a conflicting vote from one of the voters.
    Quorum(Vec<Vote>),
    /// A prevote quorum together with the block body.
    ValidBlock {
        block: Block,
        prevotes: Vec<Vote>,
    },
    Status(Status),
    Committed(CommittedBlock),
}

#[derive(Serialize, Deserialize)]
struct Envelope<M> {
    magic: [u8; 4],
    version: u16,
    cluster: ClusterId,
    message: M,
}

pub(crate) fn codec() -> impl Options {
    bincode::DefaultOptions::new()
        .with_fixint_encoding()
        .reject_trailing_bytes()
        .with_limit(MAX_WIRE_BYTES as u64)
}

/// Why received bytes were dropped before reaching the engine.
#[derive(Debug, thiserror::Error)]
pub enum DecodeError {
    #[error("not a BFT message of a supported version. Next step: Check that every peer runs the same engine and version.")]
    WrongProtocol,
    #[error("message belongs to another cluster. Next step: Check that every peer uses the same cluster name and validators.")]
    WrongCluster,
    #[error("malformed message: {0}. Next step: Check that every peer runs a compatible version.")]
    Malformed(#[from] bincode::Error),
}

impl Message {
    pub fn encode(&self, cluster: &ClusterId) -> Result<Vec<u8>, bincode::Error> {
        codec().serialize(&Envelope {
            magic: WIRE_MAGIC,
            version: WIRE_VERSION,
            cluster: *cluster,
            message: self,
        })
    }

    /// Decodes bytes from an untrusted peer, checking the engine, version and
    /// cluster before looking at the body.
    pub fn decode(cluster: &ClusterId, bytes: &[u8]) -> Result<Self, DecodeError> {
        const HEADER: usize = 4 + 2 + 32;
        if bytes.len() < HEADER
            || bytes[..4] != WIRE_MAGIC
            || bytes[4..6] != WIRE_VERSION.to_le_bytes()
        {
            return Err(DecodeError::WrongProtocol);
        }
        if bytes[6..HEADER] != cluster.0 {
            return Err(DecodeError::WrongCluster);
        }
        if bytes.len() > MAX_WIRE_BYTES {
            return Err(bincode::Error::from(bincode::ErrorKind::SizeLimit).into());
        }
        Ok(codec().deserialize::<Envelope<Self>>(bytes)?.message)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ids(n: usize) -> Vec<ValidatorId> {
        (0..n as u8).map(|i| ValidatorId([i; 32])).collect()
    }

    #[test]
    fn two_quorums_always_share_a_correct_validator() {
        for n in MIN_VALIDATORS..=MAX_VALIDATORS {
            let set = ValidatorSet::new(0, ids(n)).unwrap();
            let (f, q) = (set.max_faults(), set.quorum());
            assert!(3 * f < n && n <= 3 * f + 3, "n={n}");
            assert!(
                2 * q - n > f,
                "n={n}: quorums may meet in faulty nodes only"
            );
            assert!(q <= n - f, "n={n}: faulty nodes could block a quorum");
        }
    }

    #[test]
    fn unusable_validator_sets_are_refused() {
        let new = |ids| Genesis::new("test", ids).map(|_| ());
        assert_eq!(new(ids(3)), Err(MembershipError::Size(3)));
        assert_eq!(new(ids(65)), Err(MembershipError::Size(65)));
        let mut twice = ids(4);
        twice.push(twice[0]);
        assert_eq!(new(twice), Err(MembershipError::Duplicate(ids(1)[0])));
    }

    #[test]
    fn a_membership_change_needs_a_quorum_and_the_new_key() {
        let keys: Vec<_> = (1..=6).map(|i| ValidatorKey::from_seed(&[i; 32])).collect();
        let id = |i: usize| keys[i].id();
        let genesis = Genesis::new("test", (0..4).map(id).collect()).unwrap();
        let (cluster, set) = (genesis.cluster, &genesis.validators);
        let signed = |cluster: &ClusterId, epoch, change, signers: &[usize]| {
            let approvals = signers
                .iter()
                .map(|i| Reconfigure::approve(cluster, set, &change, &keys[*i]).unwrap())
                .collect();
            Reconfigure {
                epoch,
                change,
                approvals,
            }
        };
        let add = MembershipChange::Add(id(4));
        let valid = |change: Reconfigure| change.next_set(&cluster, set).is_some();

        assert!(valid(signed(&cluster, 0, add, &[0, 1, 2, 4])));
        assert!(!valid(signed(&cluster, 0, add, &[0, 1, 4])), "no quorum");
        assert!(!valid(signed(&cluster, 0, add, &[0, 1, 2, 3])), "no key");
        assert!(!valid(signed(&cluster, 0, add, &[0, 1, 1, 4])), "repeated");
        assert!(
            !valid(signed(&cluster, 0, add, &[0, 1, 2, 4, 5])),
            "outsider"
        );
        assert!(!valid(signed(&cluster, 1, add, &[0, 1, 2, 4])), "old epoch");
        let foreign = ClusterId([9; 32]);
        assert!(!valid(signed(&foreign, 0, add, &[0, 1, 2, 4])), "replay");
        // Approvals for one change do not carry over to another.
        let mut other = signed(&cluster, 0, add, &[0, 1, 2, 4]);
        other.change = MembershipChange::Add(id(5));
        assert!(!valid(other));
        // Four validators cannot become three.
        assert!(set.apply(&MembershipChange::Remove(id(0))).is_err());
    }

    #[test]
    fn any_bytes_from_the_network_are_handled() {
        let cluster = ClusterId([3; 32]);
        let key = ValidatorKey::from_seed(&[1; 32]);
        let vote = Vote::sign_unchecked(&cluster, &key, VoteKind::Prevote, (0, 1, 0), None);
        let message = Message::Votes(vec![vote]);
        let bytes = message.encode(&cluster).unwrap();
        assert_eq!(Message::decode(&cluster, &bytes).unwrap(), message);
        for i in 0..bytes.len() {
            assert!(Message::decode(&cluster, &bytes[..i]).is_err());
            for value in [0, 0x7f, 0xff] {
                let mut changed = bytes.clone();
                changed[i] = value;
                // Must not panic or allocate what the length field claims.
                if let Ok(Message::Votes(votes)) = Message::decode(&cluster, &changed) {
                    for changed in votes.iter().filter(|changed| **changed != vote) {
                        assert!(!changed.verify(&cluster), "byte {i} is not signed");
                    }
                }
            }
        }
        let mut longer = bytes.clone();
        longer.push(0);
        assert!(Message::decode(&cluster, &longer).is_err());
    }
}
