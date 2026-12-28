//! Consensus-mode selection: one switch between the engines this crate can
//! be built with, chosen by the trust model of the underlying P2P mesh.
//!
//! [`ConsensusNode`] is a thin wrapper that erases the engine choice
//! behind a unified API (`propose`, `subscribe_committed`, `is_leader`,
//! …). Engines are driven identically once constructed; only the
//! fault model and wire protocol differ:
//!
//! | Mode | Fault model | Engine | Availability |
//! |------|-------------|--------|--------------|
//! | `ConsensusMode::Trusted` | crash faults (CFT) | Raft: no signatures, majority quorum | always |
//! | `ConsensusMode::Untrusted` | Byzantine faults, `f = (n-1)/3` | chained HotStuff: signed quorum certificates, `n - f` quorum | `hotstuff` feature |
//!
//! The wire protocols are incompatible, so **every node in a cluster
//! must be built in the same mode**; there is no runtime negotiation.
//!
//! Cargo unifies features across a build, so another crate may enable
//! `hotstuff` for you. Code written for the default build keeps compiling
//! if it names the type as `ConsensusNode<S>` (the HotStuff parameters have
//! defaults) and keeps a wildcard arm when matching on the enums, which are
//! `#[non_exhaustive]` in the default build.

use crate::error::Result;
#[cfg(feature = "hotstuff")]
use crate::hotstuff::{
    crypto::{CryptoProvider, NoopCrypto},
    node::HotStuffNode,
    storage::{BlockStore, MemoryBlockStore},
};
use crate::node::RaftNode;
use crate::state::Role;
use crate::storage::RaftStorage;
use mistlib_core::runtime::AsyncRuntime;
use mistlib_core::types::NodeId;
use std::sync::Arc;
use tokio::sync::{broadcast, mpsc};

/// A committed command in execution order: the unified type every engine
/// feeds into [`ConsensusNode::subscribe_committed`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CommittedCommand {
    /// Global execution sequence. HotStuff counts commands from 1 without
    /// gaps. For Raft it is the log index, which always increases but skips
    /// the entries Raft adds itself: membership changes, and one after a
    /// leader change that left entries uncommitted.
    pub sequence: u64,
    /// Raft term of the entry, or HotStuff view of the block, that carried
    /// the command.
    pub view: u64,
    pub command: Vec<u8>,
}

/// Which consensus engine a node runs. The wire protocols are
/// incompatible; every node in a cluster must use the same mode.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[cfg_attr(not(feature = "hotstuff"), non_exhaustive)]
pub enum ConsensusMode {
    /// Trusted P2P mesh: peers may crash but never lie. Runs Raft —
    /// cheaper (no signatures, majority quorum) and lower latency.
    Trusted,
    /// Untrusted P2P mesh: up to `f = (n - 1) / 3` peers may be
    /// Byzantine. Runs chained HotStuff with signed quorum
    /// certificates. Requires the `hotstuff` feature.
    #[cfg(feature = "hotstuff")]
    Untrusted,
}

/// A consensus node with the engine choice erased. Construct with
/// [`trusted`](Self::trusted) (Raft). Enabling the `hotstuff` feature adds
/// an `untrusted` constructor for the HotStuff engine.
#[cfg(not(feature = "hotstuff"))]
#[non_exhaustive]
pub enum ConsensusNode<S: RaftStorage + 'static> {
    /// [`ConsensusMode::Trusted`] — a running [`RaftNode`].
    Raft(Arc<RaftNode<S>>),
}

/// A consensus node with the engine choice erased. Construct with
/// [`trusted`](Self::trusted) (Raft) or [`untrusted`](Self::untrusted)
/// (HotStuff) and drive both through the same unified methods.
///
/// The three type parameters are the two engines' storage/crypto
/// backends; a given value only ever uses the pair for its variant, but
/// both must be nameable at the type level. `B` and `C` have defaults so
/// that Raft-only code can name `ConsensusNode<S>` with or without the
/// `hotstuff` feature; a HotStuff node always carries the backends it was
/// built with.
#[cfg(feature = "hotstuff")]
pub enum ConsensusNode<
    S: RaftStorage + 'static,
    B: BlockStore + 'static = MemoryBlockStore,
    C: CryptoProvider + 'static = NoopCrypto,
> {
    /// [`ConsensusMode::Trusted`] — a running [`RaftNode`].
    Raft(Arc<RaftNode<S>>),
    /// [`ConsensusMode::Untrusted`] — a running [`HotStuffNode`].
    HotStuff(Arc<HotStuffNode<B, C>>),
}

/// Expands one method body into the `impl` for either shape of
/// [`ConsensusNode`], so the facade cannot drift between feature sets.
macro_rules! impl_consensus_node {
    ($($methods:tt)*) => {
        #[cfg(not(feature = "hotstuff"))]
        impl<S: RaftStorage + 'static> ConsensusNode<S> {
            $($methods)*
        }

        #[cfg(feature = "hotstuff")]
        impl<S, B, C> ConsensusNode<S, B, C>
        where
            S: RaftStorage + 'static,
            B: BlockStore + 'static,
            C: CryptoProvider + 'static,
        {
            $($methods)*
        }
    };
}

impl_consensus_node! {
    /// Wraps a Raft node ([`ConsensusMode::Trusted`]).
    pub fn trusted(node: Arc<RaftNode<S>>) -> Self {
        Self::Raft(node)
    }

    /// Wraps a HotStuff node ([`ConsensusMode::Untrusted`]).
    #[cfg(feature = "hotstuff")]
    pub fn untrusted(node: Arc<HotStuffNode<B, C>>) -> Self {
        Self::HotStuff(node)
    }

    /// The mode this node was built in.
    pub fn mode(&self) -> ConsensusMode {
        match self {
            Self::Raft(_) => ConsensusMode::Trusted,
            #[cfg(feature = "hotstuff")]
            Self::HotStuff(_) => ConsensusMode::Untrusted,
        }
    }

    /// Proposes a command. Succeeds only on the current leader; both
    /// engines return [`crate::error::RaftError::NotLeader`] otherwise.
    /// The `u64` is the Raft log index / HotStuff view the command was
    /// accepted at, not proof of commit — watch
    /// [`subscribe_committed`](Self::subscribe_committed) for that.
    pub async fn propose(&self, command: Vec<u8>) -> Result<u64> {
        match self {
            Self::Raft(node) => node.propose(command).await,
            #[cfg(feature = "hotstuff")]
            Self::HotStuff(node) => node.propose(command).await,
        }
    }

    /// Whether this node currently leads. For Raft this means role
    /// `Leader`; for HotStuff, leadership of the current view.
    pub fn is_leader(&self) -> bool {
        match self {
            Self::Raft(node) => node.role() == Some(Role::Leader),
            #[cfg(feature = "hotstuff")]
            Self::HotStuff(node) => node.is_leader(),
        }
    }

    /// The believed current leader, if known.
    pub fn leader_hint(&self) -> Option<NodeId> {
        match self {
            Self::Raft(node) => node.leader_hint(),
            #[cfg(feature = "hotstuff")]
            Self::HotStuff(node) => node.leader_hint(),
        }
    }

    pub fn add_peer(&self, peer: NodeId) {
        match self {
            Self::Raft(node) => node.add_peer(peer),
            #[cfg(feature = "hotstuff")]
            Self::HotStuff(node) => node.add_peer(peer),
        }
    }

    pub fn remove_peer(&self, peer: NodeId) {
        match self {
            Self::Raft(node) => node.remove_peer(peer),
            #[cfg(feature = "hotstuff")]
            Self::HotStuff(node) => node.remove_peer(peer),
        }
    }

    pub fn shutdown(&self) {
        match self {
            Self::Raft(node) => node.shutdown(),
            #[cfg(feature = "hotstuff")]
            Self::HotStuff(node) => node.shutdown(),
        }
    }

    /// Subscribes to committed commands as a unified
    /// [`CommittedCommand`] stream, in execution order.
    ///
    /// The two engines expose different native channels — Raft a
    /// `broadcast::Receiver<LogEntry>`, HotStuff a
    /// `broadcast::Receiver<CommittedCommand>` — so this spawns a small
    /// forwarding task on `runtime` that normalizes both into one
    /// `mpsc` receiver. For Raft, `LogEntry { term, index, command }`
    /// maps to `CommittedCommand { sequence: index, view: term,
    /// command }`. An `mpsc` (rather than another broadcast) is returned
    /// because there is a single owned forwarding source per call and no
    /// need to fan out again.
    ///
    /// Lifecycle: the forwarding task terminates as soon as the returned
    /// receiver is dropped (detected via the sender's `closed()`) or the
    /// engine's committed channel closes (e.g. on shutdown), so a dropped
    /// subscriber never leaves a task parked on the next upstream commit.
    pub fn subscribe_committed(
        &self,
        runtime: &Arc<dyn AsyncRuntime>,
    ) -> mpsc::UnboundedReceiver<CommittedCommand> {
        let (tx, rx) = mpsc::unbounded_channel();
        match self {
            Self::Raft(node) => {
                let mut source = node.subscribe_committed();
                runtime.spawn(Box::pin(async move {
                    loop {
                        tokio::select! {
                            // Returned receiver was dropped: stop forwarding
                            // instead of parking on the next upstream commit.
                            _ = tx.closed() => break,
                            recv = source.recv() => match recv {
                                Ok(entry) => {
                                    let cmd = CommittedCommand {
                                        sequence: entry.index,
                                        view: entry.term,
                                        command: entry.command,
                                    };
                                    if tx.send(cmd).is_err() {
                                        break; // consumer dropped
                                    }
                                }
                                // A slow consumer that fell behind the
                                // broadcast ring; skip the gap and continue.
                                Err(broadcast::error::RecvError::Lagged(_)) => continue,
                                Err(broadcast::error::RecvError::Closed) => break,
                            },
                        }
                    }
                }));
            }
            #[cfg(feature = "hotstuff")]
            Self::HotStuff(node) => {
                let mut source = node.subscribe_committed();
                runtime.spawn(Box::pin(async move {
                    loop {
                        tokio::select! {
                            _ = tx.closed() => break,
                            recv = source.recv() => match recv {
                                Ok(cmd) => {
                                    if tx.send(cmd).is_err() {
                                        break; // consumer dropped
                                    }
                                }
                                Err(broadcast::error::RecvError::Lagged(_)) => continue,
                                Err(broadcast::error::RecvError::Closed) => break,
                            },
                        }
                    }
                }));
            }
        }
        rx
    }
}
