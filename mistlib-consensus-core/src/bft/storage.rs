//! Durable storage: the contract a platform implements, and the records the
//! engine keeps in it.

use super::crypto::{BlockId, ClusterId, CommandId, Hasher, ValidatorKey};
use super::safety::SafetyRecord;
use super::types::{CommittedBlock, Genesis, Payload, ValidatorSet};
use crate::error::{RaftError, Result};
use async_trait::async_trait;
use mistlib_core::types::HostSendSync;
use serde::{de::DeserializeOwned, Deserialize, Serialize};
use std::collections::{BTreeMap, HashSet};
use std::sync::Mutex;

/// One key and its new value.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StoreWrite {
    pub key: String,
    pub value: Vec<u8>,
}

/// A small key-value store that survives crashes.
///
/// Agreement depends on this contract:
///
/// - [`commit`](Self::commit) applies all writes or none, and returns `Ok`
///   only once they survive a power loss. If the platform cannot tell, it
///   must return an error.
/// - Reads see every acknowledged write.
/// - Damage is reported as an error, never as a missing or older value.
/// - Only one node at a time may have the store open.
///
/// The store also holds the signing key, so wiping it retires the validator's
/// identity along with its voting record. Never copy or restore only a part
/// of it, and never bring back an old copy.
#[cfg_attr(target_arch = "wasm32", async_trait(?Send))]
#[cfg_attr(not(target_arch = "wasm32"), async_trait)]
pub trait DurableStore: HostSendSync {
    async fn get(&self, key: &str) -> Result<Option<Vec<u8>>>;
    async fn commit(&self, writes: Vec<StoreWrite>) -> Result<()>;
}

/// A store that forgets everything with the process. For tests and demos
/// only: a validator that restarts without its record can help fork the log.
#[derive(Debug, Default)]
pub struct VolatileStore(Mutex<BTreeMap<String, Vec<u8>>>);

impl VolatileStore {
    pub fn new() -> Self {
        Self::default()
    }

    /// Applies writes synchronously; used by simulations.
    pub fn apply(&self, writes: Vec<StoreWrite>) {
        let mut map = self.0.lock().unwrap();
        for write in writes {
            map.insert(write.key, write.value);
        }
    }
}

#[cfg_attr(target_arch = "wasm32", async_trait(?Send))]
#[cfg_attr(not(target_arch = "wasm32"), async_trait)]
impl DurableStore for VolatileStore {
    async fn get(&self, key: &str) -> Result<Option<Vec<u8>>> {
        Ok(self.0.lock().unwrap().get(key).cloned())
    }

    async fn commit(&self, writes: Vec<StoreWrite>) -> Result<()> {
        self.apply(writes);
        Ok(())
    }
}

const FORMAT: u16 = 1;
const IDENTITY: &str = "identity";
const TIP: &str = "tip";
const SAFETY: &str = "safety";

fn block_key(height: u64) -> String {
    format!("block/{height:020}")
}

fn corrupt(what: &str) -> RaftError {
    RaftError::Storage(format!(
        "{what} is damaged or incomplete; refusing to vote with it"
    ))
}

fn checksum(key: &str, body: &[u8]) -> [u8; 32] {
    Hasher::new("record")
        .bytes(key.as_bytes())
        .bytes(body)
        .finish()
}

fn write(key: impl Into<String>, value: &impl Serialize) -> Result<StoreWrite> {
    let key = key.into();
    let body = bincode::serialize(value)?;
    // The checksum covers the key too, so values cannot trade places. Not
    // every platform detects damage by itself.
    Ok(StoreWrite {
        value: bincode::serialize(&(FORMAT, checksum(&key, &body), body))?,
        key,
    })
}

async fn read<T: DeserializeOwned>(store: &dyn DurableStore, key: &str) -> Result<Option<T>> {
    let Some(bytes) = store.get(key).await? else {
        return Ok(None);
    };
    match bincode::deserialize::<(u16, [u8; 32], Vec<u8>)>(&bytes) {
        Ok((FORMAT, sum, body)) if sum == checksum(key, &body) => {
            Ok(Some(bincode::deserialize(&body)?))
        }
        _ => Err(corrupt(key)),
    }
}

/// Loads the signing key kept in `store`, creating it on first use. Share
/// [`ValidatorKey::id`] with the other validators to build the
/// [`Genesis`].
pub async fn open_identity(store: &dyn DurableStore) -> Result<ValidatorKey> {
    if let Some(seed) = read::<[u8; 32]>(store, IDENTITY).await? {
        return Ok(ValidatorKey::from_seed(&seed));
    }
    if store.get(TIP).await?.is_some() || store.get(SAFETY).await?.is_some() {
        return Err(corrupt(IDENTITY));
    }
    let mut seed = [0; 32];
    rand::RngCore::fill_bytes(&mut rand::rngs::OsRng, &mut seed);
    store.commit(vec![write(IDENTITY, &seed)?]).await?;
    Ok(ValidatorKey::from_seed(&seed))
}

/// The end of the decided chain.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct Tip {
    pub cluster: ClusterId,
    /// 0 before the first decision.
    pub height: u64,
    pub block: BlockId,
    /// Sequence number the next command gets.
    pub next_sequence: u64,
    /// The validators of the next height.
    pub validators: ValidatorSet,
}

impl Tip {
    pub(crate) fn genesis(genesis: &Genesis) -> Self {
        Self {
            cluster: genesis.cluster,
            height: 0,
            block: genesis.root(),
            next_sequence: 1,
            validators: genesis.validators.clone(),
        }
    }

    /// The tip after `block`, or `None` if it does not extend this one.
    pub(crate) fn extend(&self, block: &super::types::Block) -> Option<Self> {
        if (block.height, block.epoch, block.parent)
            != (self.height + 1, self.validators.epoch, self.block)
        {
            return None;
        }
        Some(Self {
            cluster: self.cluster,
            height: block.height,
            block: block.id(&self.cluster),
            next_sequence: self.next_sequence + block.commands().len() as u64,
            validators: match &block.payload {
                Payload::Commands(_) => self.validators.clone(),
                Payload::Reconfigure(change) => change.next_set(&self.cluster, &self.validators)?,
            },
        })
    }
}

/// A decided block as kept in the store.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StoredBlock {
    /// Sequence number of the block's first command.
    pub first_sequence: u64,
    pub committed: CommittedBlock,
}

/// What must be durable before the engine's next effects run.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PersistRecord {
    pub safety: SafetyRecord,
    /// A new decision, written in the same unit as the safety record.
    pub decided: Option<(StoredBlock, Tip)>,
}

impl PersistRecord {
    pub fn writes(&self) -> Result<Vec<StoreWrite>> {
        let mut writes = vec![write(SAFETY, &self.safety)?];
        if let Some((block, tip)) = &self.decided {
            writes.push(write(block_key(tip.height), block)?);
            writes.push(write(TIP, tip)?);
        }
        Ok(writes)
    }
}

/// State read back at startup.
#[derive(Debug, Clone)]
pub struct Recovered {
    pub(crate) tip: Tip,
    pub(crate) safety: SafetyRecord,
    pub(crate) committed_ids: HashSet<CommandId>,
}

pub async fn load_block(store: &dyn DurableStore, height: u64) -> Result<Option<StoredBlock>> {
    read(store, &block_key(height)).await
}

/// Reads the chain and the safety record, checking that they fit together
/// and belong to `genesis`. A new store is initialized.
pub async fn recover(store: &dyn DurableStore, genesis: &Genesis) -> Result<Recovered> {
    let start = Tip::genesis(genesis);
    let (tip, safety) = match (
        read::<Tip>(store, TIP).await?,
        read::<SafetyRecord>(store, SAFETY).await?,
    ) {
        (Some(tip), Some(safety)) => (tip, safety),
        (None, None) => {
            let safety = SafetyRecord::new(genesis.cluster, genesis.validators.epoch, 1);
            store
                .commit(vec![write(TIP, &start)?, write(SAFETY, &safety)?])
                .await?;
            (start.clone(), safety)
        }
        _ => return Err(corrupt("the voting record")),
    };
    if tip.cluster != genesis.cluster || safety.cluster != genesis.cluster {
        return Err(RaftError::Storage(
            "the store belongs to another cluster".into(),
        ));
    }

    // Replaying the hash chain checks every block and rebuilds the validator
    // set and the IDs of all decided commands.
    let mut replayed = start;
    let mut committed_ids = HashSet::new();
    while replayed.height < tip.height {
        let height = replayed.height + 1;
        let stored = load_block(store, height)
            .await?
            .filter(|stored| stored.first_sequence == replayed.next_sequence)
            .ok_or_else(|| corrupt(&block_key(height)))?;
        let block = &stored.committed.block;
        replayed = replayed
            .extend(block)
            .ok_or_else(|| corrupt(&block_key(height)))?;
        for command in block.commands() {
            if !committed_ids.insert(command.id()) {
                return Err(corrupt(&block_key(height)));
            }
        }
    }
    if replayed != tip
        || (safety.height, safety.epoch) != (tip.height + 1, tip.validators.epoch)
        || !safety.is_consistent()
    {
        return Err(corrupt("the voting record"));
    }
    Ok(Recovered {
        tip,
        safety,
        committed_ids,
    })
}
