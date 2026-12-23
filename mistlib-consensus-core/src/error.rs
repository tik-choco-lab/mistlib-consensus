use mistlib_core::types::NodeId;
use thiserror::Error;

#[derive(Debug, Error)]
pub enum RaftError {
    #[error("this node is not the leader (leader hint: {leader_hint:?}). Next step: Retry on the indicated leader, or wait for a leader to be elected if none is shown.")]
    NotLeader { leader_hint: Option<NodeId> },

    #[error("node is shutting down. Next step: Reconnect to a running node and check the action's status before retrying.")]
    ShuttingDown,

    #[error("storage error: {0}. Next step: Check that the node's storage is accessible and has free space before retrying.")]
    Storage(String),

    #[error("transport error: {0}. Next step: Check the peer connections and wait for them to recover before retrying.")]
    Transport(String),

    #[error("serialization error: {0}. Next step: Check that the data matches the expected format and that participating nodes use compatible versions.")]
    Serialization(#[from] bincode::Error),

    #[error("could not decode consensus message (possible consensus-mode mismatch between Raft and HotStuff): {0}. Next step: Check that all nodes in the session use the same consensus mode and compatible versions.")]
    MessageDecode(#[source] bincode::Error),

    #[error("internal channel closed. Next step: Reconnect to a running node and check the action's status before retrying.")]
    ChannelClosed,

    #[error("invalid quorum certificate: {0}. Next step: Check the validator set and signatures, then obtain a valid certificate from the network.")]
    InvalidCertificate(String),

    #[error("invalid block: {0}. Next step: Use the error details to correct the block before resubmitting it.")]
    InvalidBlock(String),

    #[error("node is not in the validator set. Next step: Send the request to a node in the current validator set.")]
    NotValidator,
}

/// Alias for readers coming from the consensus-mode facade; every engine
/// shares this error type. The certificate, block and validator variants are
/// only produced with the `hotstuff` feature but always exist, so enabling it
/// never changes which arms a `match` needs.
pub type ConsensusError = RaftError;

pub type Result<T> = std::result::Result<T, RaftError>;

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeSet;

    #[test]
    fn every_error_message_has_a_next_step() {
        let codec_error = || bincode::ErrorKind::Custom("invalid data".into()).into();
        let errors = [
            RaftError::NotLeader {
                leader_hint: Some(NodeId("node-2".into())),
            },
            RaftError::NotLeader { leader_hint: None },
            RaftError::ShuttingDown,
            RaftError::Storage("disk full".into()),
            RaftError::Transport("peer disconnected".into()),
            RaftError::Serialization(codec_error()),
            RaftError::MessageDecode(codec_error()),
            RaftError::ChannelClosed,
            RaftError::InvalidCertificate("invalid signature".into()),
            RaftError::InvalidBlock("missing parent".into()),
            RaftError::NotValidator,
        ];

        // Every variant must appear in `errors` above. A new variant fails to
        // compile in `variant_index` until it gets an index, and then fails
        // this check until a sample of it is added to `errors`.
        let covered: BTreeSet<usize> = errors.iter().map(variant_index).collect();
        assert_eq!(
            covered,
            (0..VARIANT_COUNT).collect::<BTreeSet<usize>>(),
            "add a sample of every RaftError variant to this test"
        );

        for error in errors {
            let message = error.to_string();
            assert!(!message.trim().is_empty(), "{error:?}");
            let (_, hint) = message.split_once(". Next step: ").expect(&message);
            assert!(!hint.trim().is_empty(), "{message}");
            let hint = hint.to_lowercase();
            assert!(
                ACTION_CUES.iter().any(|cue| hint.contains(cue)),
                "next-step hint has no action cue ({ACTION_CUES:?}): {message}"
            );
        }
    }

    /// Words that tell the caller what to do; each hint must contain one.
    const ACTION_CUES: &[&str] = &["try", "check", "use", "send", "wait", "reconnect"];

    const VARIANT_COUNT: usize = 10;

    /// Exhaustive on purpose (no wildcard arm), so adding a variant forces
    /// this test to be updated.
    fn variant_index(error: &RaftError) -> usize {
        match error {
            RaftError::NotLeader { .. } => 0,
            RaftError::ShuttingDown => 1,
            RaftError::Storage(_) => 2,
            RaftError::Transport(_) => 3,
            RaftError::Serialization(_) => 4,
            RaftError::MessageDecode(_) => 5,
            RaftError::ChannelClosed => 6,
            RaftError::InvalidCertificate(_) => 7,
            RaftError::InvalidBlock(_) => 8,
            RaftError::NotValidator => 9,
        }
    }
}
