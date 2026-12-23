//! Three of four validators decide a command in one process; the fourth is
//! offline. The stores are volatile; a real validator needs a durable one.

use async_trait::async_trait;
use mistlib_consensus_core::bft::*;
use mistlib_consensus_core::{NodeId, Result};
use mistlib_core::runtime::{AsyncRuntime, BoxTask};
use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

struct Tokio;

#[async_trait]
impl AsyncRuntime for Tokio {
    fn spawn(&self, future: BoxTask) {
        tokio::spawn(future);
    }

    async fn sleep(&self, duration: Duration) {
        tokio::time::sleep(duration).await;
    }
}

type Mesh = Arc<Mutex<HashMap<NodeId, Arc<BftNode>>>>;

struct Loopback {
    me: NodeId,
    mesh: Mesh,
}

#[async_trait]
impl BftTransport for Loopback {
    async fn send(&self, to: &NodeId, bytes: &[u8]) -> Result<()> {
        let peer = self.mesh.lock().unwrap().get(to).cloned();
        peer.map_or(Ok(()), |peer| peer.handle_incoming(&self.me, bytes))
    }
}

#[tokio::main]
async fn main() -> std::result::Result<(), Box<dyn std::error::Error>> {
    // Each device creates its key once, in its own store, and shares the ID.
    let stores = [(); 4].map(|()| Arc::new(VolatileStore::new()));
    let mut validators = Vec::new();
    for store in &stores {
        validators.push(open_identity(&**store).await?.id());
    }
    let genesis = Genesis::new("example", validators)?;

    let mesh = Mesh::default();
    let mut nodes = Vec::new();
    for (name, store) in ["1", "2", "3"].into_iter().zip(stores) {
        let me = NodeId(name.into());
        let node = BftNode::start(BftNodeOptions {
            genesis: genesis.clone(),
            config: BftConfig::default(),
            validator: Arc::new(AcceptAll),
            runtime: Arc::new(Tokio),
            transport: Arc::new(Loopback {
                me: me.clone(),
                mesh: mesh.clone(),
            }),
            store,
        })
        .await?;
        mesh.lock().unwrap().insert(me.clone(), node.clone());
        nodes.push((me, node));
    }
    for (me, node) in &nodes {
        for (peer, _) in nodes.iter().filter(|(peer, _)| peer != me) {
            node.connect(peer.clone());
        }
    }

    nodes[0].1.submit(b"hello".to_vec()).await?;
    for (me, node) in &nodes {
        let command = node.committed_from(1).next().await?.expect("still running");
        let text = String::from_utf8_lossy(&command.data);
        println!("validator {} applied #{} {text}", me.0, command.sequence);
    }
    Ok(())
}
