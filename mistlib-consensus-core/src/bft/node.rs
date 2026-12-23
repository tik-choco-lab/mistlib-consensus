//! Async driver: clock, network, storage and limits around the [`Engine`].

use super::crypto::{CommandId, ValidatorId, ValidatorKey};
use super::engine::{
    BftConfig, CommandValidator, Effect, Engine, HaltReason, Input, Progress, BLOCKS_PER_REPLY,
};
use super::mempool::SubmitError;
use super::storage::{load_block, open_identity, recover, DurableStore};
use super::transport::BftTransport;
use super::types::*;
use crate::error::{RaftError, Result};
use mistlib_core::runtime::AsyncRuntime;
use mistlib_core::types::NodeId;
use std::collections::{HashMap, VecDeque};
use std::sync::{Arc, Mutex};
use tokio::sync::{broadcast, mpsc, oneshot, watch};
use web_time::Duration;

/// Messages waiting to be sent to one peer. More are dropped and repaired by
/// the next status exchange.
const OUTBOUND_PER_PEER: usize = 64;
/// Received messages of one peer waiting for the engine.
const INBOUND_PER_PEER: usize = 1024;
const INBOUND_BYTES_PER_PEER: usize = 8 * 1024 * 1024;
/// Bytes of decided blocks read for one catch-up reply.
const CATCH_UP_BYTES: usize = 4 * 1024 * 1024;

/// What a [`BftNode`] is built from.
pub struct BftNodeOptions {
    pub genesis: Genesis,
    pub config: BftConfig,
    pub validator: Arc<dyn CommandValidator>,
    pub runtime: Arc<dyn AsyncRuntime>,
    pub transport: Arc<dyn BftTransport>,
    /// Holds the signing key, the voting record and the decided blocks. The
    /// node must be its only user.
    pub store: Arc<dyn DurableStore>,
}

/// A decided command. `sequence` starts at 1 and has no gaps.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DecidedCommand {
    pub sequence: u64,
    pub height: u64,
    pub epoch: u64,
    pub id: CommandId,
    pub data: Vec<u8>,
}

enum Event {
    Input(Input),
    Received {
        from: NodeId,
        message: Message,
        size: usize,
    },
    Submit(
        Command,
        oneshot::Sender<std::result::Result<CommandId, SubmitError>>,
    ),
    Approve(
        MembershipChange,
        oneshot::Sender<std::result::Result<Approval, MembershipError>>,
    ),
    Reconfigure(
        Reconfigure,
        oneshot::Sender<std::result::Result<(), MembershipError>>,
    ),
    Shutdown,
}

/// Connected peers and what they have sent that still waits for the engine.
#[derive(Default)]
struct Peers {
    outbound: HashMap<NodeId, mpsc::Sender<Arc<Vec<u8>>>>,
    /// Messages and bytes per peer. Kept over a reconnect, which would
    /// otherwise reset the limit while the old messages still wait.
    queued: HashMap<NodeId, (usize, usize)>,
}

/// A running BFT node: a validator if the current set contains its key,
/// otherwise a learner that follows the decisions without voting.
pub struct BftNode {
    key: ValidatorKey,
    cluster: super::crypto::ClusterId,
    runtime: Arc<dyn AsyncRuntime>,
    transport: Arc<dyn BftTransport>,
    store: Arc<dyn DurableStore>,
    events: mpsc::UnboundedSender<Event>,
    peers: Mutex<Peers>,
    progress: watch::Receiver<Progress>,
    decided: watch::Receiver<u64>,
    evidence: broadcast::Sender<Evidence>,
}

impl BftNode {
    /// Restores the state from the store and starts taking part. Fails,
    /// without having signed anything, if the stored state is damaged.
    pub async fn start(options: BftNodeOptions) -> Result<Arc<Self>> {
        let BftNodeOptions {
            genesis,
            config,
            validator,
            runtime,
            transport,
            store,
        } = options;
        let key = open_identity(&*store).await?;
        let recovered = recover(&*store, &genesis).await?;
        let height = recovered.tip.height;
        let engine = Engine::new(key.clone(), config, validator, recovered);

        let (events, inbox) = mpsc::unbounded_channel();
        let (progress_tx, progress) = watch::channel(engine.progress());
        let (decided_tx, decided) = watch::channel(height);
        let node = Arc::new(Self {
            key,
            cluster: genesis.cluster(),
            runtime: runtime.clone(),
            transport,
            store,
            events,
            peers: Mutex::default(),
            progress,
            decided,
            evidence: broadcast::channel(64).0,
        });
        let driver = Driver {
            node: node.clone(),
            engine,
            progress: progress_tx,
            decided: decided_tx,
        };
        runtime.spawn(Box::pin(driver.run(inbox)));
        Ok(node)
    }

    pub fn validator_id(&self) -> ValidatorId {
        self.key.id()
    }

    /// Queues a command under a fresh ID. Any node accepts commands; watch
    /// [`committed_from`](Self::committed_from) for the decision.
    pub async fn submit(&self, data: Vec<u8>) -> std::result::Result<CommandId, SubmitError> {
        self.submit_command(Command::new(data)).await
    }

    /// Queues a command. The queue is not durable: if the node restarts
    /// before the decision, submit the same [`Command`] again. It enters the
    /// log at most once.
    pub async fn submit_command(
        &self,
        command: Command,
    ) -> std::result::Result<CommandId, SubmitError> {
        self.ask(|reply| Event::Submit(command, reply))
            .await
            .unwrap_or(Err(SubmitError::ShutDown))
    }

    /// Signs a membership change on top of the current validator set. The
    /// application decides whether the change deserves it and passes the
    /// approval on. A joining node signs the same way.
    pub async fn approve(&self, change: MembershipChange) -> Result<Approval> {
        self.ask(|reply| Event::Approve(change, reply))
            .await
            .ok_or(RaftError::ShuttingDown)?
            .map_err(|e| RaftError::InvalidBlock(e.to_string()))
    }

    /// Queues a membership change with its approvals.
    pub async fn submit_reconfigure(&self, change: Reconfigure) -> Result<()> {
        self.ask(|reply| Event::Reconfigure(change, reply))
            .await
            .ok_or(RaftError::ShuttingDown)?
            .map_err(|e| RaftError::InvalidBlock(e.to_string()))
    }

    async fn ask<T>(&self, event: impl FnOnce(oneshot::Sender<T>) -> Event) -> Option<T> {
        let (reply, answer) = oneshot::channel();
        self.events.send(event(reply)).ok()?;
        answer.await.ok()
    }

    /// Reads decided commands from `sequence` on, first from the store and
    /// then as they are decided. A slow reader never misses one.
    pub fn committed_from(&self, sequence: u64) -> CommittedStream {
        CommittedStream {
            store: self.store.clone(),
            decided: self.decided.clone(),
            next_sequence: sequence.max(1),
            next_height: None,
            buffer: VecDeque::new(),
        }
    }

    pub fn progress(&self) -> Progress {
        self.progress.borrow().clone()
    }

    pub fn watch_progress(&self) -> watch::Receiver<Progress> {
        self.progress.clone()
    }

    /// Proof of misbehavior, as it is found. Nothing is removed on its own.
    pub fn subscribe_evidence(&self) -> broadcast::Receiver<Evidence> {
        self.evidence.subscribe()
    }

    /// Starts exchanging messages with a peer. Peers and validators are
    /// separate: a peer may relay votes, and votes count by signature only.
    pub fn connect(self: &Arc<Self>, peer: NodeId) {
        let mut peers = self.peers.lock().unwrap();
        if peers.outbound.contains_key(&peer) {
            return;
        }
        // Sent under the lock, so that the engine sees connects and
        // disconnects in the same order as the peer list.
        let event = Event::Input(Input::PeerConnected(peer.clone()));
        if self.events.send(event).is_err() {
            return; // Shut down.
        }
        let (tx, mut rx) = mpsc::channel::<Arc<Vec<u8>>>(OUTBOUND_PER_PEER);
        peers.outbound.insert(peer.clone(), tx);
        drop(peers);
        let transport = self.transport.clone();
        self.runtime.spawn(Box::pin(async move {
            while let Some(bytes) = rx.recv().await {
                if let Err(err) = transport.send(&peer, &bytes).await {
                    tracing::debug!(target: "mistlib_consensus", to = %peer, ?err, "failed to send a BFT message");
                }
            }
        }));
    }

    /// Stops exchanging messages with a peer. The validators do not change.
    pub fn disconnect(&self, peer: &NodeId) {
        let mut peers = self.peers.lock().unwrap();
        if peers.outbound.remove(peer).is_some() {
            let input = Input::PeerDisconnected(peer.clone());
            let _ = self.events.send(Event::Input(input));
        }
    }

    /// Takes in bytes received from a connected peer. Bytes that do not
    /// belong here, or exceed the peer's queue, are dropped with an error.
    pub fn handle_incoming(&self, from: &NodeId, bytes: &[u8]) -> Result<()> {
        let refuse = |why: &str| Err(RaftError::Transport(format!("{why} ({from})")));
        let size = bytes.len();
        {
            let mut peers = self.peers.lock().unwrap();
            if !peers.outbound.contains_key(from) {
                return refuse("message from a peer that is not connected");
            }
            let (count, queued) = peers.queued.get(from).copied().unwrap_or_default();
            if count >= INBOUND_PER_PEER || size > INBOUND_BYTES_PER_PEER - queued {
                return refuse("too many unprocessed messages");
            }
            peers
                .queued
                .insert(from.clone(), (count + 1, queued + size));
        }
        let sent = Message::decode(&self.cluster, bytes)
            .map_err(|e| RaftError::Transport(format!("{e} ({from})")))
            .and_then(|message| {
                self.events
                    .send(Event::Received {
                        from: from.clone(),
                        message,
                        size,
                    })
                    .map_err(|_| RaftError::ShuttingDown)
            });
        if sent.is_err() {
            self.release(from, size);
        }
        sent
    }

    fn release(&self, from: &NodeId, size: usize) {
        let mut peers = self.peers.lock().unwrap();
        if let Some(queued) = peers.queued.get_mut(from) {
            *queued = (queued.0 - 1, queued.1 - size);
            if queued.0 == 0 {
                peers.queued.remove(from);
            }
        }
    }

    pub fn shutdown(&self) {
        let _ = self.events.send(Event::Shutdown);
    }
}

/// Decided commands in order, without gaps. See [`BftNode::committed_from`].
pub struct CommittedStream {
    store: Arc<dyn DurableStore>,
    decided: watch::Receiver<u64>,
    next_sequence: u64,
    next_height: Option<u64>,
    buffer: VecDeque<DecidedCommand>,
}

impl CommittedStream {
    /// The next command, or `None` once the node has shut down and every
    /// decided command was returned. Dropping the future loses nothing.
    pub async fn next(&mut self) -> Result<Option<DecidedCommand>> {
        loop {
            if let Some(command) = self.buffer.pop_front() {
                self.next_sequence = command.sequence + 1;
                return Ok(Some(command));
            }
            let height = match self.next_height {
                Some(height) => height,
                None => self.find_height().await?,
            };
            self.next_height = Some(height);
            if self.decided.wait_for(|tip| *tip >= height).await.is_err() {
                return Ok(None);
            }
            let stored = self.load(height).await?;
            let block = stored.committed.block;
            self.buffer = (stored.first_sequence..)
                .zip(block.commands())
                .filter(|(sequence, _)| *sequence >= self.next_sequence)
                .map(|(sequence, command)| DecidedCommand {
                    sequence,
                    height,
                    epoch: block.epoch,
                    id: command.id(),
                    data: command.data.clone(),
                })
                .collect();
            self.next_height = Some(height + 1);
        }
    }

    async fn load(&self, height: u64) -> Result<super::storage::StoredBlock> {
        load_block(&*self.store, height)
            .await?
            .ok_or_else(|| RaftError::Storage(format!("decided block {height} is missing")))
    }

    /// The first height whose block may hold `next_sequence`.
    async fn find_height(&self) -> Result<u64> {
        let (mut low, mut high) = (1, *self.decided.borrow() + 1);
        // Invariant: every block below `low` ends before `next_sequence`, and
        // `high` is the first unknown height or a block that reaches it.
        while low < high {
            let middle = low + (high - low) / 2;
            let stored = self.load(middle).await?;
            let end = stored.first_sequence + stored.committed.block.commands().len() as u64;
            if end > self.next_sequence {
                high = middle;
            } else {
                low = middle + 1;
            }
        }
        Ok(low)
    }
}

struct Driver {
    node: Arc<BftNode>,
    engine: Engine,
    progress: watch::Sender<Progress>,
    decided: watch::Sender<u64>,
}

impl Driver {
    async fn run(mut self, mut inbox: mpsc::UnboundedReceiver<Event>) {
        let effects = self.engine.start();
        self.apply(effects).await;
        while let Some(event) = inbox.recv().await {
            match event {
                Event::Shutdown => break,
                Event::Input(input) => {
                    let effects = self.engine.step(input);
                    self.apply(effects).await;
                }
                Event::Received {
                    from,
                    message,
                    size,
                } => {
                    self.node.release(&from, size);
                    let effects = self.engine.step(Input::Received { from, message });
                    self.apply(effects).await;
                }
                Event::Submit(command, reply) => {
                    let result = match self.engine.submit(command) {
                        Ok((id, effects)) => {
                            self.apply(effects).await;
                            Ok(id)
                        }
                        Err(err) => Err(err),
                    };
                    let _ = reply.send(result);
                }
                Event::Approve(change, reply) => {
                    let _ = reply.send(self.engine.approve(&change));
                }
                Event::Reconfigure(change, reply) => {
                    let result = match self.engine.submit_reconfigure(change) {
                        Ok(effects) => {
                            self.apply(effects).await;
                            Ok(())
                        }
                        Err(err) => Err(err),
                    };
                    let _ = reply.send(result);
                }
            }
        }
        // Ends the send tasks; dropping `decided` ends the streams.
        inbox.close();
        self.node.peers.lock().unwrap().outbound.clear();
    }

    /// Carries out effects in order. The order is what makes votes safe:
    /// nothing after a `Persist` happens before the write is durable.
    async fn apply(&mut self, effects: Vec<Effect>) {
        for effect in effects {
            match effect {
                Effect::Persist(record) => {
                    let written = match record.writes() {
                        Ok(writes) => self.node.store.commit(writes).await,
                        Err(err) => Err(err),
                    };
                    if let Err(err) = written {
                        let reason = HaltReason::Storage(err.to_string());
                        tracing::error!(target: "mistlib_consensus", %reason, "BFT node stopped");
                        self.engine.halt(reason.clone());
                        // The engine is already past the failed write; keep
                        // showing the last progress that is durable.
                        self.progress.send_modify(|p| p.halted = Some(reason));
                        return;
                    }
                }
                Effect::Send { to, message } => self.send(Some(&to), &message),
                Effect::Broadcast(message) => self.send(None, &message),
                Effect::ServeBlocks { to, from_height } => self.serve(&to, from_height).await,
                Effect::SetTimer { id, after_ms } => {
                    let runtime = self.node.runtime.clone();
                    let events = self.node.events.clone();
                    self.node.runtime.spawn(Box::pin(async move {
                        runtime.sleep(Duration::from_millis(after_ms)).await;
                        let _ = events.send(Event::Input(Input::Timer(id)));
                    }));
                }
                Effect::Decided { height } => {
                    self.decided.send_replace(height);
                }
                Effect::Misbehavior(evidence) => {
                    tracing::warn!(target: "mistlib_consensus", culprit = %evidence.culprit(), "validator signed conflicting messages");
                    let _ = self.node.evidence.send(evidence);
                }
                Effect::Halted(reason) => {
                    tracing::error!(target: "mistlib_consensus", %reason, "BFT node stopped");
                }
            }
        }
        let progress = self.engine.progress();
        if let Some(HaltReason::Storage(_)) = progress.halted {
            return;
        }
        self.progress.send_if_modified(|current| {
            let changed = *current != progress;
            *current = progress;
            changed
        });
    }

    fn send(&self, to: Option<&NodeId>, message: &Message) {
        let bytes = match message.encode(&self.node.cluster) {
            Ok(bytes) => Arc::new(bytes),
            Err(err) => {
                tracing::error!(target: "mistlib_consensus", ?err, "could not encode a BFT message");
                return;
            }
        };
        let peers = self.node.peers.lock().unwrap();
        for (peer, outbound) in peers.outbound.iter() {
            if to.is_none_or(|to| to == peer) {
                let _ = outbound.try_send(bytes.clone());
            }
        }
    }

    async fn serve(&self, to: &NodeId, from_height: u64) {
        let mut bytes = 0;
        for height in from_height..from_height.saturating_add(BLOCKS_PER_REPLY) {
            match load_block(&*self.node.store, height).await {
                Ok(Some(stored)) => {
                    bytes += stored
                        .committed
                        .block
                        .commands()
                        .iter()
                        .map(Command::encoded_len)
                        .sum::<usize>();
                    self.send(Some(to), &Message::Committed(stored.committed));
                    if bytes > CATCH_UP_BYTES {
                        return;
                    }
                }
                Ok(None) => return,
                Err(err) => {
                    tracing::warn!(target: "mistlib_consensus", ?err, "could not read a decided block");
                    return;
                }
            }
        }
    }
}
