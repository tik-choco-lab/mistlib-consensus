//! Signing keys, validator identities and domain-separated digests.
//!
//! A validator's identity *is* its Ed25519 public key, so there is no
//! separate registry that could drift between nodes. Every digest starts
//! with a purpose string and the cluster ID, which keeps a signature from
//! being replayed as another message type or in another cluster.

use ed25519_dalek::{Signer, SigningKey, VerifyingKey};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::fmt;

/// Signature operations of the calling thread, for measurements.
#[cfg(feature = "bft-op-count")]
pub mod op_count {
    use std::cell::Cell;

    thread_local! {
        static OPS: Cell<(u64, u64)> = const { Cell::new((0, 0)) };
    }

    pub(super) fn add(signed: u64, verified: u64) {
        OPS.with(|ops| ops.set((ops.get().0 + signed, ops.get().1 + verified)));
    }

    /// `(signatures made, signatures verified)` so far.
    pub fn get() -> (u64, u64) {
        OPS.with(Cell::get)
    }
}

fn write_hex(f: &mut fmt::Formatter<'_>, bytes: &[u8]) -> fmt::Result {
    bytes.iter().try_for_each(|b| write!(f, "{b:02x}"))
}

macro_rules! hash_type {
    ($(#[$doc:meta])* $name:ident) => {
        $(#[$doc])*
        #[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
        pub struct $name(pub [u8; 32]);

        impl fmt::Display for $name {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                write_hex(f, &self.0)
            }
        }

        impl fmt::Debug for $name {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                write!(f, concat!(stringify!($name), "("))?;
                write_hex(f, &self.0[..4])?;
                f.write_str(")")
            }
        }

        impl std::str::FromStr for $name {
            type Err = ParseIdError;

            /// Parses the 64-digit hexadecimal form printed by `Display`.
            fn from_str(s: &str) -> Result<Self, ParseIdError> {
                if s.len() != 64 || !s.bytes().all(|b| b.is_ascii_hexdigit()) {
                    return Err(ParseIdError);
                }
                let mut out = [0; 32];
                for (i, byte) in out.iter_mut().enumerate() {
                    *byte = u8::from_str_radix(&s[2 * i..2 * i + 2], 16).map_err(|_| ParseIdError)?;
                }
                Ok(Self(out))
            }
        }
    };
}

/// The text is not a 64-digit hexadecimal ID.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("expected a 64-digit hexadecimal ID. Next step: Check that the whole ID was copied.")]
pub struct ParseIdError;

hash_type!(
    /// A validator's Ed25519 public key.
    ValidatorId
);
hash_type!(
    /// Hash of a [`Block`](super::Block), bound to its cluster.
    BlockId
);
hash_type!(
    /// Hash of a [`Command`](super::Command), nonce included.
    CommandId
);
hash_type!(
    /// Hash of a [`Genesis`](super::Genesis). Messages of another cluster are dropped.
    ClusterId
);

/// An Ed25519 signature.
#[derive(Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct Signature([u8; 32], [u8; 32]);

impl Signature {
    /// Fills the field until the digest of the other fields is signed.
    pub(super) const MISSING: Self = Self([0; 32], [0; 32]);
}

impl fmt::Debug for Signature {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Signature(")?;
        write_hex(f, &self.0[..4])?;
        f.write_str(")")
    }
}

impl ValidatorId {
    pub(crate) fn verify(&self, digest: &[u8; 32], signature: &Signature) -> bool {
        #[cfg(feature = "bft-op-count")]
        op_count::add(0, 1);
        let mut bytes = [0; 64];
        bytes[..32].copy_from_slice(&signature.0);
        bytes[32..].copy_from_slice(&signature.1);
        // `verify_strict` rejects small-order keys and malleable signatures,
        // so evidence that verifies here verifies for everyone.
        VerifyingKey::from_bytes(&self.0).is_ok_and(|key| {
            key.verify_strict(digest, &ed25519_dalek::Signature::from_bytes(&bytes))
                .is_ok()
        })
    }
}

/// A validator's signing key.
///
/// Create it with [`open_identity`](super::storage::open_identity), which
/// keeps it in the same store as the safety record. There is deliberately no
/// way to export it: a copy without the matching record can vote twice.
#[derive(Clone)]
pub struct ValidatorKey(SigningKey);

impl ValidatorKey {
    pub(crate) fn from_seed(seed: &[u8; 32]) -> Self {
        Self(SigningKey::from_bytes(seed))
    }

    /// A reproducible key for tests and simulations. Never use one for a
    /// real validator: anyone who knows the seed can sign with it.
    pub fn insecure_from_seed(seed: [u8; 32]) -> Self {
        Self::from_seed(&seed)
    }

    pub fn id(&self) -> ValidatorId {
        ValidatorId(self.0.verifying_key().to_bytes())
    }

    pub(crate) fn sign(&self, digest: &[u8; 32]) -> Signature {
        #[cfg(feature = "bft-op-count")]
        op_count::add(1, 0);
        let bytes = self.0.sign(digest).to_bytes();
        let (mut a, mut b) = ([0; 32], [0; 32]);
        a.copy_from_slice(&bytes[..32]);
        b.copy_from_slice(&bytes[32..]);
        Signature(a, b)
    }
}

impl fmt::Debug for ValidatorKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "ValidatorKey({:?}, secret redacted)", self.id())
    }
}

/// Builds a digest from a purpose string and fixed-order fields. Variable
/// length fields are length-prefixed, so two field lists never collide.
pub(crate) struct Hasher(Sha256);

impl Hasher {
    pub fn new(purpose: &str) -> Self {
        Self(Sha256::new()).text("mistlib-bft/v1").text(purpose)
    }

    fn text(self, text: &str) -> Self {
        self.bytes(text.as_bytes())
    }

    pub fn bytes(mut self, bytes: &[u8]) -> Self {
        self.0.update((bytes.len() as u64).to_le_bytes());
        self.0.update(bytes);
        self
    }

    pub fn hash(mut self, hash: &[u8; 32]) -> Self {
        self.0.update(hash);
        self
    }

    pub fn u64(mut self, value: u64) -> Self {
        self.0.update(value.to_le_bytes());
        self
    }

    /// Hashes a tag byte and, if present, the value.
    pub fn option(mut self, value: Option<&[u8]>) -> Self {
        self.0.update([value.is_some() as u8]);
        if let Some(value) = value {
            self = self.bytes(value);
        }
        self
    }

    pub fn finish(self) -> [u8; 32] {
        self.0.finalize().into()
    }
}
