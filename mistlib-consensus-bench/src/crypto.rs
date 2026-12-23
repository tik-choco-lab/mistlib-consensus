//! Real Ed25519 signatures with call counters. The public-key registry is
//! shared by all nodes of the process, so per-node memory excludes it.

use ed25519_dalek::{Signature, Signer, SigningKey, Verifier, VerifyingKey};
use mistlib_consensus_core::hotstuff::crypto::CryptoProvider;
use mistlib_consensus_core::NodeId;
use std::cell::Cell;
use std::collections::HashMap;
use std::sync::Arc;

thread_local! {
    static OPS: Cell<(u64, u64)> = const { Cell::new((0, 0)) };
}

/// `(signatures made, signatures verified)` on this thread so far.
pub fn ops() -> (u64, u64) {
    OPS.with(Cell::get)
}

pub type Registry = Arc<HashMap<NodeId, VerifyingKey>>;

/// Dummy key derived from the node number. For measurement only.
fn key(node: usize) -> SigningKey {
    let mut seed = [0x42; 32];
    seed[..8].copy_from_slice(&(node as u64).to_le_bytes());
    SigningKey::from_bytes(&seed)
}

pub fn registry(ids: &[NodeId]) -> Registry {
    Arc::new(
        ids.iter()
            .enumerate()
            .map(|(i, id)| (id.clone(), key(i).verifying_key()))
            .collect(),
    )
}

pub struct CountingCrypto {
    key: SigningKey,
    registry: Registry,
    /// Emit signatures that never verify.
    corrupt: bool,
}

impl CountingCrypto {
    pub fn new(node: usize, registry: Registry, corrupt: bool) -> Self {
        Self {
            key: key(node),
            registry,
            corrupt,
        }
    }
}

impl CryptoProvider for CountingCrypto {
    fn sign(&self, digest: &[u8; 32]) -> Vec<u8> {
        OPS.with(|o| o.set((o.get().0 + 1, o.get().1)));
        let mut sig = self.key.sign(digest).to_bytes().to_vec();
        if self.corrupt {
            sig[0] ^= 1;
        }
        sig
    }

    fn verify(&self, signer: &NodeId, digest: &[u8; 32], sig: &[u8]) -> bool {
        OPS.with(|o| o.set((o.get().0, o.get().1 + 1)));
        let (Some(key), Ok(sig)) = (self.registry.get(signer), Signature::from_slice(sig)) else {
            return false;
        };
        key.verify(digest, &sig).is_ok()
    }
}
