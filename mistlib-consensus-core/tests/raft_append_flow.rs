//! `RaftNode` on a network with a delay, in Tokio's paused time: append
//! traffic must not grow while commands arrive faster than one round trip.
#![cfg(not(target_arch = "wasm32"))]

mod common;

use async_trait::async_trait;
use common::{test_runtime, wait_for_leader_among};
use mistlib_consensus_core::{
    LogEntry, MemoryStorage, NodeId, RaftConfig, RaftMessage, RaftNode, RaftTransport,
};
use std::collections::HashMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::sync::mpsc;

const ONE_WAY: Duration = Duration::from_millis(30);

type Routes = HashMap<NodeId, mpsc::UnboundedSender<(NodeId, RaftMessage)>>;

struct DelayedTransport {
    from: NodeId,
    routes: Arc<Routes>,
    appends: Arc<AtomicUsize>,
}

#[async_trait]
impl RaftTransport for DelayedTransport {
    async fn send(&self, to: &NodeId, msg: RaftMessage) -> mistlib_consensus_core::Result<()> {
        if matches!(msg, RaftMessage::AppendEntries { .. }) {
            self.appends.fetch_add(1, Ordering::SeqCst);
        }
        let (tx, from) = (self.routes[to].clone(), self.from.clone());
        tokio::spawn(async move {
            tokio::time::sleep(ONE_WAY).await;
            let _ = tx.send((from, msg));
        });
        Ok(())
    }
}

/// Appends sent in each of ten seconds, with four nodes.
async fn appends_per_second(commands_per_second: u32) -> Vec<usize> {
    let ids: Vec<_> = (0..4).map(|i| NodeId(format!("n{i}"))).collect();
    let appends = Arc::new(AtomicUsize::new(0));
    let (routes, inbound): (Routes, Vec<_>) = ids
        .iter()
        .map(|id| {
            let (tx, rx) = mpsc::unbounded_channel();
            ((id.clone(), tx), rx)
        })
        .unzip();
    let routes = Arc::new(routes);
    let runtime = test_runtime();
    let mut nodes = HashMap::new();
    let mut applied = Vec::new();
    for (id, rx) in ids.iter().zip(inbound) {
        let node = RaftNode::new(
            id.clone(),
            ids.iter().filter(|p| *p != id).cloned().collect(),
            RaftConfig::default(),
            Arc::clone(&runtime),
            Arc::new(DelayedTransport {
                from: id.clone(),
                routes: Arc::clone(&routes),
                appends: Arc::clone(&appends),
            }),
            MemoryStorage::new(),
        );
        node.attach_inbound(rx);
        let log = Arc::new(Mutex::new(Vec::<LogEntry>::new()));
        let (mut committed, sink) = (node.subscribe_committed(), Arc::clone(&log));
        tokio::spawn(async move {
            while let Ok(entry) = committed.recv().await {
                sink.lock().unwrap().push(entry);
            }
        });
        node.start();
        applied.push(log);
        nodes.insert(id.clone(), node);
    }
    let leader = wait_for_leader_among(&nodes, &ids, Duration::from_secs(10)).await;
    tokio::time::sleep(Duration::from_secs(1)).await;

    let mut counts = Vec::new();
    let mut sent = Vec::new();
    for second in 0..10 {
        let before = appends.load(Ordering::SeqCst);
        for i in 0..commands_per_second {
            let command = (second * commands_per_second + i).to_be_bytes().to_vec();
            nodes[&leader].propose(command.clone()).await.unwrap();
            sent.push(command);
            tokio::time::sleep(Duration::from_secs(1) / commands_per_second).await;
        }
        counts.push(appends.load(Ordering::SeqCst) - before);
    }
    tokio::time::sleep(Duration::from_secs(1)).await;
    for log in applied {
        let commands: Vec<_> = log
            .lock()
            .unwrap()
            .iter()
            .map(|e| e.command.clone())
            .collect();
        assert_eq!(commands, sent, "every node applies every command once");
    }
    nodes.values().for_each(|n| n.shutdown());
    counts
}

#[tokio::test(start_paused = true)]
async fn append_traffic_of_the_driver_does_not_grow_under_load() {
    for rate in [20, 100] {
        let counts = appends_per_second(rate).await;
        // Per follower: 20 heartbeats, and one append per 60 ms round trip.
        let limit = 3 * (20 + 17 + 3);
        assert!(
            counts.iter().all(|c| *c <= limit),
            "{rate} commands per second, limit {limit}: {counts:?}"
        );
    }
}
