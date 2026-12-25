//! Measurement harness for the consensus engines. See `docs/benchmarks.ja.md`.
//!
//! The same engines run in two ways: [`sim`] drives them over a simulated
//! network in virtual time, [`live`] runs every node on its own OS thread.

pub mod alloc;
#[cfg(feature = "bft")]
pub mod bft_engine;
#[cfg(feature = "hotstuff")]
pub mod bft_proto;
pub mod client;
#[cfg(feature = "hotstuff")]
pub mod crypto;
pub mod engine;
pub mod live;
pub mod sim;
pub mod stats;
