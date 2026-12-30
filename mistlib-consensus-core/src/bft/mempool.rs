//! Commands waiting for a decision, oldest first.

use super::crypto::CommandId;
use super::engine::HaltReason;
use super::types::{Command, MAX_COMMAND_BYTES};
use mistlib_core::types::NodeId;
use std::collections::{BTreeMap, HashMap};

/// Commands queued per source (each peer, and this node itself).
pub const MAX_PENDING_PER_SOURCE: usize = 256;
/// Bytes queued per source.
pub const MAX_PENDING_BYTES_PER_SOURCE: usize = 1024 * 1024;

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum SubmitError {
    #[error("the command exceeds {MAX_COMMAND_BYTES} bytes. Next step: Send large data another way and submit a reference to it.")]
    TooLarge,
    #[error("the command was rejected by the application's rules. Next step: Check the command before submitting it again.")]
    Rejected,
    #[error("too many commands are waiting. Next step: Wait for pending commands to be decided and try again.")]
    Full,
    #[error("the node stopped: {0}")]
    Halted(HaltReason),
    #[error("the node was shut down. Next step: Reconnect to a running node and submit the same command again.")]
    ShutDown,
}

#[derive(Debug, Clone)]
struct Entry {
    source: Option<NodeId>,
    command: Command,
    /// Status tick in which it was queued.
    since: u64,
}

#[derive(Debug, Clone, Default)]
pub(crate) struct Mempool {
    order: BTreeMap<u64, (CommandId, Entry)>,
    index: HashMap<CommandId, u64>,
    usage: HashMap<Option<NodeId>, (usize, usize)>,
    next: u64,
}

impl Mempool {
    /// Queues a command. `source` is the peer it came from, so that one peer
    /// cannot fill the queue for everyone.
    pub fn insert(
        &mut self,
        source: Option<&NodeId>,
        id: CommandId,
        command: Command,
        since: u64,
    ) -> Result<(), SubmitError> {
        if self.index.contains_key(&id) {
            return Ok(());
        }
        let source = source.cloned();
        let size = command.encoded_len();
        let (count, bytes) = self.usage.get(&source).copied().unwrap_or_default();
        if count >= MAX_PENDING_PER_SOURCE || bytes + size > MAX_PENDING_BYTES_PER_SOURCE {
            return Err(SubmitError::Full);
        }
        self.usage.insert(source.clone(), (count + 1, bytes + size));
        self.index.insert(id, self.next);
        let entry = Entry {
            source,
            command,
            since,
        };
        self.order.insert(self.next, (id, entry));
        self.next += 1;
        Ok(())
    }

    pub fn remove(&mut self, id: &CommandId) {
        let Some((_, entry)) = self.index.remove(id).and_then(|i| self.order.remove(&i)) else {
            return;
        };
        if let Some(usage) = self.usage.get_mut(&entry.source) {
            usage.0 -= 1;
            usage.1 -= entry.command.encoded_len();
            if usage.0 == 0 {
                self.usage.remove(&entry.source);
            }
        }
    }

    pub fn contains(&self, id: &CommandId) -> bool {
        self.index.contains_key(id)
    }

    pub fn is_empty(&self) -> bool {
        self.order.is_empty()
    }

    pub fn ids(&self) -> impl Iterator<Item = CommandId> + '_ {
        self.order.values().map(|(id, _)| *id)
    }

    /// Position the next queued command will get.
    pub fn end(&self) -> u64 {
        self.next
    }

    /// The oldest `limit` commands, without those that are probably still on
    /// their way: queued in tick `after` or later and from position `joined` on.
    pub fn settled(
        &self,
        limit: usize,
        after: u64,
        joined: u64,
    ) -> impl Iterator<Item = (&CommandId, &Command)> {
        self.order
            .iter()
            .take(limit)
            .filter(move |(position, (_, entry))| entry.since < after || **position < joined)
            .map(|(_, (id, entry))| (id, &entry.command))
    }

    pub fn iter(&self) -> impl Iterator<Item = (&CommandId, &Command)> {
        self.order.values().map(|(id, entry)| (id, &entry.command))
    }
}
