//! Four BFT nodes on Tokio with file stores, talking through mistlib's
//! `L1Transport`.
#![cfg(feature = "bft")]

use async_trait::async_trait;
use mistlib_consensus_core::bft::*;
use mistlib_consensus_native::bft::{spawn_native_bft, FileStore};
use mistlib_consensus_native::NodeId;
use mistlib_core::layers::l1::{L1Notifier, L1Transport};
use mistlib_core::types::DeliveryMethod;
use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::Duration;

type Mesh = Arc<Mutex<HashMap<String, Arc<BftNode>>>>;

struct Link {
    me: NodeId,
    mesh: Mesh,
}

#[async_trait]
impl L1Transport for Link {
    fn update_position(&self, _x: f32, _y: f32, _z: f32) {}

    async fn send_message(
        &self,
        target: &NodeId,
        data: bytes::Bytes,
        _method: DeliveryMethod,
    ) -> mistlib_core::error::Result<()> {
        let node = self.mesh.lock().unwrap().get(&target.0).cloned();
        if let Some(node) = node {
            let _ = node.handle_incoming(&self.me, &data);
        }
        Ok(())
    }

    async fn broadcast(
        &self,
        _data: bytes::Bytes,
        _method: DeliveryMethod,
    ) -> mistlib_core::error::Result<()> {
        unreachable!("the driver addresses every peer itself")
    }
}

async fn start(root: &std::path::Path, mesh: &Mesh) -> Vec<Arc<BftNode>> {
    let stores: Vec<_> = (0..4)
        .map(|i| Arc::new(FileStore::open(root.join(i.to_string())).unwrap()))
        .collect();
    let mut ids = Vec::new();
    for store in &stores {
        ids.push(open_identity(&**store).await.unwrap().id());
    }
    let genesis = Genesis::new("native", ids).unwrap();
    let mut nodes = Vec::new();
    for (i, store) in stores.into_iter().enumerate() {
        let me = NodeId(i.to_string());
        let link = Arc::new(Link {
            me: me.clone(),
            mesh: mesh.clone(),
        });
        let node = spawn_native_bft(
            genesis.clone(),
            BftConfig::default(),
            Arc::new(AcceptAll),
            Arc::new(BftMistTransport::new(link)),
            store,
        )
        .await
        .unwrap();
        mesh.lock().unwrap().insert(me.0, node.clone());
        nodes.push(node);
    }
    for (i, node) in nodes.iter().enumerate() {
        let notifier = BftPeerNotifier(node.clone());
        for peer in (0..4).filter(|p| *p != i) {
            notifier.notify_connected(&NodeId(peer.to_string()));
        }
    }
    nodes
}

async fn read(node: &BftNode, from: u64, count: usize) -> Vec<Vec<u8>> {
    let mut stream = node.committed_from(from);
    let mut commands = Vec::new();
    while commands.len() < count {
        let next = tokio::time::timeout(Duration::from_secs(20), stream.next());
        commands.push(next.await.expect("in time").unwrap().unwrap().data);
    }
    commands
}

#[tokio::test(flavor = "multi_thread")]
async fn nodes_agree_and_continue_from_their_files() {
    let root: PathBuf =
        std::env::temp_dir().join(format!("mistlib-bft-e2e-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);
    let mesh = Mesh::default();
    let nodes = start(&root, &mesh).await;
    for (i, node) in nodes.iter().enumerate() {
        node.submit(vec![i as u8]).await.unwrap();
    }
    let first = read(&nodes[0], 1, 4).await;
    for node in &nodes {
        assert_eq!(read(node, 1, 4).await, first);
        assert_eq!(read(node, 3, 2).await, first[2..]);
    }

    for node in &nodes {
        node.shutdown();
    }
    mesh.lock().unwrap().clear();
    drop(nodes);
    // The files unlock once the last task lets go of its node.
    let nodes = loop {
        tokio::time::sleep(Duration::from_millis(100)).await;
        if (0..4).all(|i| FileStore::open(root.join(i.to_string())).is_ok()) {
            break start(&root, &mesh).await;
        }
    };
    nodes[3].submit(b"after".to_vec()).await.unwrap();
    for node in &nodes {
        let log = read(node, 1, 5).await;
        assert_eq!(log[..4], first);
        assert_eq!(log[4], b"after");
        node.shutdown();
    }
    let _ = std::fs::remove_dir_all(&root);
}
