//! Byzantine fault tolerant consensus for untrusted meshes, tolerating
//! `f = floor((n - 1) / 3)` arbitrary faults among `n >= 4` validators.
//!
//! [`Engine`] holds the rules and is free of I/O. [`BftNode`] drives it with
//! mistlib's [`AsyncRuntime`](mistlib_core::runtime::AsyncRuntime), a
//! [`BftTransport`] and a [`DurableStore`]. The protocol is a Tendermint-style
//! two-vote algorithm; see `docs/bft-engine-design.ja.md`.
//!
//! Experimental and not audited. The feature is off by default.

// On wasm32 mistlib's runtime types are not `Send`; the `Arc`s are shared with
// native code.
#![cfg_attr(target_arch = "wasm32", allow(clippy::arc_with_non_send_sync))]

pub mod crypto;
pub mod engine;
mod mempool;
pub mod node;
pub mod safety;
pub mod storage;
mod tally;
pub mod transport;
pub mod types;

pub use crypto::{BlockId, ClusterId, CommandId, Signature, ValidatorId, ValidatorKey};
pub use engine::{
    AcceptAll, BftConfig, CommandValidator, Effect, Engine, HaltReason, Input, Progress, Step,
    TimerId, TimerKind,
};
pub use mempool::{SubmitError, MAX_PENDING_BYTES_PER_SOURCE, MAX_PENDING_PER_SOURCE};
pub use node::{BftNode, BftNodeOptions, CommittedStream, DecidedCommand};
pub use safety::SafetyRecord;
pub use storage::{open_identity, DurableStore, StoreWrite, VolatileStore};
pub use transport::{BftMistTransport, BftPeerNotifier, BftTransport};
pub use types::*;
