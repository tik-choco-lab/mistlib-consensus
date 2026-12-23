//! The mode facade as a Raft-only application uses it. Runs with and without
//! the `hotstuff` feature: the same source must compile and behave the same
//! either way, because Cargo may turn the feature on for the whole build.
#![cfg(not(target_arch = "wasm32"))]

use async_trait::async_trait;
use mistlib_consensus_core::{
    CommittedCommand, ConsensusMode, ConsensusNode, MemoryStorage, NodeId, RaftConfig, RaftMessage,
    RaftNode, RaftTransport, Result,
};
use mistlib_core::runtime::{AsyncRuntime, BoxTask};
use std::sync::Arc;
use std::time::Duration;

struct TestRuntime;

#[async_trait]
impl AsyncRuntime for TestRuntime {
    fn spawn(&self, future: BoxTask) {
        tokio::spawn(future);
    }

    async fn sleep(&self, duration: Duration) {
        tokio::time::sleep(duration).await;
    }
}

struct NullTransport;

#[async_trait]
impl RaftTransport for NullTransport {
    async fn send(&self, _: &NodeId, _: RaftMessage) -> Result<()> {
        Ok(())
    }
}

#[tokio::test]
async fn raft_only_facade_commits_with_any_feature_set() {
    let runtime: Arc<dyn AsyncRuntime> = Arc::new(TestRuntime);
    let raft = RaftNode::new(
        NodeId("solo".into()),
        vec![],
        RaftConfig::default(),
        Arc::clone(&runtime),
        Arc::new(NullTransport),
        MemoryStorage::new(),
    );
    raft.start();
    let node: ConsensusNode<MemoryStorage> = ConsensusNode::trusted(raft);
    assert_eq!(node.mode(), ConsensusMode::Trusted);

    let mut committed = node.subscribe_committed(&runtime);
    tokio::time::timeout(Duration::from_secs(5), async {
        while !node.is_leader() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("single node should elect itself");
    assert_eq!(node.leader_hint(), Some(NodeId("solo".into())));

    let index = node.propose(b"hello".to_vec()).await.unwrap();
    let CommittedCommand {
        sequence, command, ..
    } = tokio::time::timeout(Duration::from_secs(5), committed.recv())
        .await
        .expect("commit timed out")
        .expect("committed stream closed");
    assert_eq!((sequence, command), (index, b"hello".to_vec()));

    node.shutdown();
}
