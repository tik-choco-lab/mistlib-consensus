//! Transport for already encoded messages.

use super::node::BftNode;
use crate::error::{RaftError, Result};
use async_trait::async_trait;
use mistlib_core::layers::l1::{L1Notifier, L1Transport};
use mistlib_core::types::{DeliveryMethod, HostSendSync, NodeId};
use std::sync::Arc;

/// Delivers bytes to one peer. Losing, delaying, repeating or reordering them
/// is harmless: every vote is signed and lost messages are sent again.
#[cfg_attr(target_arch = "wasm32", async_trait(?Send))]
#[cfg_attr(not(target_arch = "wasm32"), async_trait)]
pub trait BftTransport: HostSendSync {
    async fn send(&self, to: &NodeId, bytes: &[u8]) -> Result<()>;
}

/// Sends over mistlib's [`L1Transport`]. Pass received bytes to
/// [`BftNode::handle_incoming`].
pub struct BftMistTransport(Arc<dyn L1Transport>);

impl BftMistTransport {
    pub fn new(inner: Arc<dyn L1Transport>) -> Self {
        Self(inner)
    }
}

#[cfg_attr(target_arch = "wasm32", async_trait(?Send))]
#[cfg_attr(not(target_arch = "wasm32"), async_trait)]
impl BftTransport for BftMistTransport {
    async fn send(&self, to: &NodeId, bytes: &[u8]) -> Result<()> {
        self.0
            .send_message(to, bytes.to_vec().into(), DeliveryMethod::ReliableOrdered)
            .await
            .map_err(|e| RaftError::Transport(e.to_string()))
    }
}

/// Keeps a node's peer list in step with the mesh. Only the message paths
/// change; a disconnect never changes the validators.
pub struct BftPeerNotifier(pub Arc<BftNode>);

impl L1Notifier for BftPeerNotifier {
    fn notify_connected(&self, node_id: &NodeId) {
        self.0.connect(node_id.clone());
    }

    fn notify_disconnected(&self, node_id: &NodeId) {
        self.0.disconnect(node_id);
    }

    fn notify_node_position_updated(&self, _node_id: &NodeId, _x: f32, _y: f32, _z: f32) {}
}
