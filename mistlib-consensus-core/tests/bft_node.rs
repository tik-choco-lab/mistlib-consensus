//! The async driver around the BFT engine, on Tokio's paused clock.
#![cfg(not(target_arch = "wasm32"))]

use async_trait::async_trait;
use mistlib_consensus_core::bft::*;
use mistlib_consensus_core::{NodeId, RaftError, Result};
use mistlib_core::runtime::{AsyncRuntime, BoxTask};
use std::collections::HashMap;
use std::sync::atomic::{AtomicI64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

struct Runtime;

#[async_trait]
impl AsyncRuntime for Runtime {
    fn spawn(&self, future: BoxTask) {
        tokio::spawn(future);
    }

    async fn sleep(&self, duration: Duration) {
        tokio::time::sleep(duration).await;
    }
}

#[derive(Default)]
struct Mesh {
    nodes: Mutex<HashMap<NodeId, Arc<BftNode>>>,
    /// Votes sent, by sender.
    votes: Mutex<HashMap<NodeId, Vec<Vote>>>,
}

struct Link {
    me: NodeId,
    cluster: ClusterId,
    mesh: Arc<Mesh>,
}

#[async_trait]
impl BftTransport for Link {
    async fn send(&self, to: &NodeId, bytes: &[u8]) -> Result<()> {
        tokio::time::sleep(Duration::from_millis(10)).await;
        if let Ok(Message::Votes(votes)) = Message::decode(&self.cluster, bytes) {
            let mut sent = self.mesh.votes.lock().unwrap();
            sent.entry(self.me.clone()).or_default().extend(votes);
        }
        let node = self.mesh.nodes.lock().unwrap().get(to).cloned();
        if let Some(node) = node {
            let _ = node.handle_incoming(&self.me, bytes);
        }
        Ok(())
    }
}

/// Fails every write once the allowance is used up.
struct Flaky {
    inner: VolatileStore,
    writes_left: AtomicI64,
    commits: AtomicUsize,
}

impl Flaky {
    fn new(writes: i64) -> Arc<Self> {
        Arc::new(Self {
            inner: VolatileStore::new(),
            writes_left: AtomicI64::new(writes),
            commits: AtomicUsize::new(0),
        })
    }
}

#[async_trait]
impl DurableStore for Flaky {
    async fn get(&self, key: &str) -> Result<Option<Vec<u8>>> {
        self.inner.get(key).await
    }

    async fn commit(&self, writes: Vec<StoreWrite>) -> Result<()> {
        // A slow disk: the vote must not overtake the write.
        tokio::time::sleep(Duration::from_millis(5)).await;
        if self.writes_left.fetch_sub(1, Ordering::SeqCst) <= 0 {
            return Err(RaftError::Storage("disk full".into()));
        }
        self.commits.fetch_add(1, Ordering::SeqCst);
        self.inner.commit(writes).await
    }
}

fn id(i: usize) -> NodeId {
    NodeId(format!("n{i}"))
}

struct Cluster {
    mesh: Arc<Mesh>,
    genesis: Genesis,
    stores: Vec<Arc<Flaky>>,
    nodes: Vec<Arc<BftNode>>,
}

impl Cluster {
    async fn start(stores: Vec<Arc<Flaky>>) -> Self {
        let mut ids = Vec::new();
        for store in &stores {
            ids.push(open_identity(&**store).await.unwrap().id());
        }
        let mut cluster = Self {
            mesh: Arc::default(),
            genesis: Genesis::new("driver", ids).unwrap(),
            stores,
            nodes: Vec::new(),
        };
        for i in 0..cluster.stores.len() {
            let node = cluster.boot(i).await.unwrap();
            cluster.nodes.push(node);
        }
        cluster
    }

    async fn boot(&self, i: usize) -> Result<Arc<BftNode>> {
        let node = BftNode::start(BftNodeOptions {
            genesis: self.genesis.clone(),
            config: BftConfig::default(),
            validator: Arc::new(AcceptAll),
            runtime: Arc::new(Runtime),
            transport: Arc::new(Link {
                me: id(i),
                cluster: self.genesis.cluster(),
                mesh: self.mesh.clone(),
            }),
            store: self.stores[i].clone(),
        })
        .await?;
        self.mesh.nodes.lock().unwrap().insert(id(i), node.clone());
        for peer in (0..self.stores.len()).filter(|p| *p != i) {
            node.connect(id(peer));
        }
        Ok(node)
    }
}

async fn read(stream: &mut CommittedStream) -> DecidedCommand {
    let next = tokio::time::timeout(Duration::from_secs(120), stream.next());
    next.await.expect("in time").unwrap().expect("running")
}

#[tokio::test(start_paused = true)]
async fn late_and_slow_readers_see_every_command() {
    let cluster = Cluster::start((0..4).map(|_| Flaky::new(i64::MAX)).collect()).await;
    let mut early = cluster.nodes[0].committed_from(1);
    let mut ids = Vec::new();
    for i in 0..30u8 {
        ids.push(cluster.nodes[i as usize % 4].submit(vec![i]).await.unwrap());
        read(&mut early).await;
    }
    for (n, node) in cluster.nodes.iter().enumerate() {
        for from in [0, 1, 17, 30] {
            let mut stream = node.committed_from(from);
            for (sequence, id) in (1..=30).zip(&ids).skip((from.max(1) - 1) as usize) {
                let command = read(&mut stream).await;
                assert_eq!((command.sequence, command.id), (sequence, *id), "node {n}");
            }
        }
    }
    // A reader ahead of the log waits, then starts at the right place.
    let mut future = cluster.nodes[1].committed_from(32);
    let first = cluster.nodes[2].submit(b"31".to_vec()).await.unwrap();
    assert_eq!(read(&mut early).await.id, first);
    cluster.nodes[2].submit(b"32".to_vec()).await.unwrap();
    assert_eq!(read(&mut future).await.data, b"32");

    cluster.nodes[1].shutdown();
    assert_eq!(future.next().await.unwrap(), None);
    assert_eq!(
        cluster.nodes[1].submit(vec![]).await,
        Err(SubmitError::ShutDown)
    );
}

#[tokio::test(start_paused = true)]
async fn a_failed_write_stops_the_node_and_nothing_else() {
    // Each allowance fails a different write of the first heights.
    for allowance in 2..12 {
        let stores = (0..4)
            .map(|i| Flaky::new(if i == 0 { allowance } else { i64::MAX }))
            .collect();
        let cluster = Cluster::start(stores).await;
        let mut stream = cluster.nodes[1].committed_from(1);
        for i in 0..5u8 {
            cluster.nodes[2].submit(vec![i]).await.unwrap();
            assert_eq!(read(&mut stream).await.data, [i]);
        }
        let progress = cluster.nodes[0].progress();
        assert!(matches!(progress.halted, Some(HaltReason::Storage(_))));
        assert!(matches!(
            cluster.nodes[0].submit(vec![]).await,
            Err(SubmitError::Halted(HaltReason::Storage(_)))
        ));
        // Every vote that left the node is backed by a completed write: a
        // write carries at most one new vote.
        let sent = cluster.mesh.votes.lock().unwrap();
        let me = cluster.nodes[0].validator_id();
        let mut own: Vec<_> = sent[&id(1)]
            .iter()
            .chain(sent.get(&id(0)).into_iter().flatten())
            .filter(|vote| vote.voter == me)
            .map(|vote| (vote.height, vote.round, vote.kind))
            .collect();
        own.sort_unstable();
        own.dedup();
        assert!(own.len() <= cluster.stores[0].commits.load(Ordering::SeqCst));
    }
}

#[tokio::test(start_paused = true)]
async fn a_node_returns_from_its_store_and_refuses_a_damaged_one() {
    let cluster = Cluster::start((0..4).map(|_| Flaky::new(i64::MAX)).collect()).await;
    let mut stream = cluster.nodes[1].committed_from(1);
    cluster.nodes[0].submit(b"one".to_vec()).await.unwrap();
    read(&mut stream).await;
    cluster.nodes[0].shutdown();
    cluster.nodes[1].submit(b"two".to_vec()).await.unwrap();
    read(&mut stream).await;

    let node = cluster.boot(0).await.unwrap();
    let mut replay = node.committed_from(1);
    assert_eq!(read(&mut replay).await.data, b"one");
    assert_eq!(read(&mut replay).await.data, b"two");
    node.shutdown();
    assert_eq!(replay.next().await.unwrap(), None);

    for key in ["safety", "tip", "identity", "block/00000000000000000001"] {
        let good = cluster.stores[0].get(key).await.unwrap().unwrap();
        let mut bad = good.clone();
        *bad.last_mut().unwrap() ^= 1;
        bad.truncate(good.len() - usize::from(key == "identity"));
        for value in [bad, vec![]] {
            let write = |value| StoreWrite {
                key: key.into(),
                value,
            };
            cluster.stores[0].commit(vec![write(value)]).await.unwrap();
            assert!(cluster.boot(0).await.is_err(), "damaged {key} was accepted");
            cluster.stores[0]
                .commit(vec![write(good.clone())])
                .await
                .unwrap();
        }
    }
    assert!(cluster.boot(0).await.is_ok());
}

#[tokio::test(start_paused = true)]
async fn only_connected_peers_of_this_cluster_are_heard() {
    let cluster = Cluster::start((0..4).map(|_| Flaky::new(i64::MAX)).collect()).await;
    let node = &cluster.nodes[0];
    let status = Message::Votes(vec![]);
    let bytes = status.encode(&cluster.genesis.cluster()).unwrap();
    node.handle_incoming(&id(1), &bytes).unwrap();
    assert!(node.handle_incoming(&id(9), &bytes).is_err());
    assert!(node.handle_incoming(&id(1), b"garbage").is_err());
    let foreign = status.encode(&ClusterId([1; 32])).unwrap();
    assert!(node.handle_incoming(&id(1), &foreign).is_err());

    // The queue limit holds even if the peer reconnects in between. Nothing
    // is processed here, because the test never yields.
    let accepted = (0..5000)
        .filter(|i| {
            if i % 100 == 0 {
                node.disconnect(&id(1));
                node.connect(id(1));
            }
            node.handle_incoming(&id(1), &bytes).is_ok()
        })
        .count();
    assert!(accepted < 1100, "{accepted} messages were queued");
    tokio::time::sleep(Duration::from_secs(1)).await;
    node.handle_incoming(&id(1), &bytes).unwrap();

    // Reconnecting changed no validators, and the cluster still works.
    assert_eq!(node.progress().validators.len(), 4);
    node.submit(b"works".to_vec()).await.unwrap();
    assert_eq!(read(&mut node.committed_from(1)).await.data, b"works");
}
