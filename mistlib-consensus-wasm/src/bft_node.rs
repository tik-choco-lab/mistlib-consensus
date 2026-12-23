use crate::{CallbackTransport, IndexedDbStore, WasmRuntime};
use js_sys::{Function, Promise, Uint8Array, JSON};
use mistlib_consensus_core::bft::{
    open_identity, AcceptAll, Approval, BftConfig, BftNode, BftNodeOptions, Command, Evidence,
    Genesis, MembershipChange, Reconfigure, Signature, ValidatorId,
};
use mistlib_consensus_core::{NodeId, RaftError};
use serde::{de::DeserializeOwned, Deserialize, Serialize};
use serde_json::json;
use std::{cell::Cell, sync::Arc};
use tokio::sync::{broadcast, Mutex};
use wasm_bindgen::prelude::*;
use wasm_bindgen_futures::future_to_promise;

/// A durable validator identity and its voting history.
#[wasm_bindgen]
pub struct WasmBftStore {
    inner: Arc<IndexedDbStore>,
    id: ValidatorId,
    started: Mutex<bool>,
    closed: Cell<bool>,
}

#[wasm_bindgen]
impl WasmBftStore {
    pub async fn open(name: String) -> Result<WasmBftStore, JsError> {
        let inner = IndexedDbStore::open(&name).await?;
        let id = match open_identity(&inner).await {
            Ok(key) => key.id(),
            Err(error) => {
                let _ = inner.close().await;
                return Err(error.into());
            }
        };
        Ok(Self {
            inner: Arc::new(inner),
            id,
            started: Mutex::new(false),
            closed: Cell::new(false),
        })
    }

    #[wasm_bindgen(js_name = validatorId)]
    pub async fn validator_id(&self) -> String {
        self.id.to_string()
    }

    /// Immediately refuses new storage operations. Await before reopening.
    pub fn close(&self) -> Promise {
        self.closed.set(true);
        self.inner.close()
    }
}

/// A BFT node with browser storage and application-provided network I/O.
#[wasm_bindgen]
pub struct WasmBftNode {
    inner: Arc<BftNode>,
    transport: Arc<CallbackTransport>,
    stopping: Cell<bool>,
}

#[wasm_bindgen]
impl WasmBftNode {
    /// Use a store once per open and the same genesis on every node and restart.
    pub async fn start(
        store: &WasmBftStore,
        cluster_name: String,
        validators_json: String,
        send_callback: Function,
        config_json: Option<String>,
    ) -> Result<WasmBftNode, JsError> {
        if store.closed.get() {
            return Err(store_closed());
        }
        let mut started = store.started.try_lock().map_err(|_| store_in_use())?;
        if *started {
            return Err(store_in_use());
        }
        let validators = parse_json::<Vec<String>>(&validators_json, "validator IDs")?
            .iter()
            .map(|id| id.parse())
            .collect::<Result<Vec<_>, _>>()?;
        let config = config_json
            .as_deref()
            .map(|json| parse_json::<Config>(json, "BFT configuration"))
            .transpose()?
            .unwrap_or_default()
            .into();
        let genesis = Genesis::new(&cluster_name, validators)?;

        let transport = Arc::new(CallbackTransport::new());
        transport.set_send_callback(send_callback);
        let inner = BftNode::start(BftNodeOptions {
            genesis,
            config,
            validator: Arc::new(AcceptAll),
            runtime: Arc::new(WasmRuntime),
            transport: transport.clone(),
            store: store.inner.clone(),
        })
        .await?;
        if store.closed.get() {
            inner.shutdown();
            return Err(store_closed());
        }
        *started = true;
        Ok(Self {
            inner,
            transport,
            stopping: Cell::new(false),
        })
    }

    pub fn connect(&self, node_id: String) -> Result<(), JsError> {
        self.check_running()?;
        self.inner.connect(NodeId(node_id));
        Ok(())
    }

    pub fn disconnect(&self, node_id: String) {
        self.inner.disconnect(&NodeId(node_id));
    }

    #[wasm_bindgen(js_name = handleIncoming)]
    pub fn handle_incoming(&self, from: String, bytes: &[u8]) -> Result<(), JsError> {
        self.check_running()?;
        Ok(self.inner.handle_incoming(&NodeId(from), bytes)?)
    }

    pub async fn submit(&self, bytes: Vec<u8>) -> Result<String, JsError> {
        self.check_running()?;
        Ok(self.inner.submit(bytes).await?.to_string())
    }

    #[wasm_bindgen(js_name = submitWithNonce)]
    pub async fn submit_with_nonce(
        &self,
        nonce16: Vec<u8>,
        bytes: Vec<u8>,
    ) -> Result<String, JsError> {
        self.check_running()?;
        let nonce = nonce16.try_into().map_err(|_| {
            JsError::new("command nonce has the wrong length. Next step: Supply exactly 16 bytes.")
        })?;
        let command = Command { nonce, data: bytes };
        Ok(self.inner.submit_command(command).await?.to_string())
    }

    /// Calls (sequence, idHex, bytes) for replay and new decisions. The returned
    /// promise settles when the stream ends or an error stops delivery.
    #[wasm_bindgen(js_name = onCommitted)]
    pub fn on_committed(&self, from_sequence: f64, callback: Function) -> Result<Promise, JsError> {
        if !(0.0..=9_007_199_254_740_991.0).contains(&from_sequence) || from_sequence.fract() != 0.0
        {
            return Err(JsError::new(
                "invalid sequence number. Next step: Supply a nonnegative safe integer.",
            ));
        }
        let mut stream = self.inner.committed_from(from_sequence as u64);
        Ok(future_to_promise(async move {
            while let Some(command) = stream.next().await.map_err(JsError::from)? {
                callback.call3(
                    &JsValue::NULL,
                    &JsValue::from_f64(command.sequence as f64),
                    &JsValue::from_str(&command.id.to_string()),
                    &Uint8Array::from(command.data.as_slice()),
                )?;
            }
            Ok(JsValue::UNDEFINED)
        }))
    }

    /// Calls the callback with live evidence proofs. Slow listeners may miss events.
    #[wasm_bindgen(js_name = onEvidence)]
    pub fn on_evidence(&self, callback: Function) -> Promise {
        let mut evidence = self.inner.subscribe_evidence();
        let mut progress = self.inner.watch_progress();
        future_to_promise(async move {
            loop {
                let event = tokio::select! {
                    _ = progress.wait_for(|_| false) => break,
                    event = evidence.recv() => event,
                };
                let proof = match event {
                    Ok(proof) => proof,
                    Err(broadcast::error::RecvError::Lagged(_)) => continue,
                    Err(broadcast::error::RecvError::Closed) => break,
                };
                let (kind, first, second) = match &proof {
                    Evidence::Votes(a, b) => ("votes", json!(a), json!(b)),
                    Evidence::Proposals(a, b) => ("proposals", json!(a), json!(b)),
                };
                let value = json!({
                    "kind": kind, "culprit": proof.culprit().to_string(),
                    "first": first, "second": second,
                });
                callback.call1(&JsValue::NULL, &JSON::parse(&value.to_string())?)?;
            }
            Ok(JsValue::UNDEFINED)
        })
    }

    /// Returns a JSON string. `halted` is null or a reason string.
    pub fn status(&self) -> String {
        let progress = self.inner.progress();
        let validators: Vec<_> = progress
            .validators
            .validators()
            .iter()
            .map(ToString::to_string)
            .collect();
        json!({
            "height": progress.height,
            "round": progress.round,
            "epoch": progress.validators.epoch,
            "validators": validators,
            "isValidator": progress.is_validator,
            "lastSequence": progress.last_sequence,
            "halted": progress.halted.map(|reason| reason.to_string()),
        })
        .to_string()
    }

    /// Returns an approval as JSON for inclusion in a reconfiguration.
    pub async fn approve(&self, change_json: String) -> Result<String, JsError> {
        self.check_running()?;
        let change = parse_json::<Change>(&change_json, "membership change")?.try_into()?;
        let approval = self.inner.approve(change).await?;
        Ok(serde_json::to_string(&JsonApproval {
            signer: approval.signer.to_string(),
            signature: approval.signature,
        })?)
    }

    #[wasm_bindgen(js_name = submitReconfigure)]
    pub async fn submit_reconfigure(&self, json: String) -> Result<(), JsError> {
        self.check_running()?;
        let change: JsonReconfigure = parse_json(&json, "reconfiguration")?;
        let approvals = change
            .approvals
            .into_iter()
            .map(|approval| {
                Ok(Approval {
                    signer: approval.signer.parse()?,
                    signature: approval.signature,
                })
            })
            .collect::<Result<Vec<_>, JsError>>()?;
        Ok(self
            .inner
            .submit_reconfigure(Reconfigure {
                epoch: change.epoch,
                change: change.change.try_into()?,
                approvals,
            })
            .await?)
    }

    /// Stops the driver. Await before closing the store when draining normally.
    pub fn shutdown(&self) -> Promise {
        self.stop();
        let mut progress = self.inner.watch_progress();
        future_to_promise(async move {
            let _ = progress.wait_for(|_| false).await;
            Ok(JsValue::UNDEFINED)
        })
    }
}

impl WasmBftNode {
    fn check_running(&self) -> Result<(), JsError> {
        if self.stopping.get() {
            return Err(RaftError::ShuttingDown.into());
        }
        Ok(())
    }

    fn stop(&self) {
        if !self.stopping.replace(true) {
            self.transport.clear_send_callback();
            self.inner.shutdown();
        }
    }
}

impl Drop for WasmBftNode {
    fn drop(&mut self) {
        self.stop();
    }
}

fn store_in_use() -> JsError {
    JsError::new("a BFT node is already using this store. Next step: Shut it down and reopen the store before starting another node.")
}

fn store_closed() -> JsError {
    JsError::new("the BFT store is closed. Next step: Reopen the store before starting a node.")
}

fn parse_json<T: DeserializeOwned>(json: &str, input: &str) -> Result<T, JsError> {
    serde_json::from_str(json).map_err(|error| {
        JsError::new(&format!(
            "could not parse {input}: {error}. Next step: Check the JSON fields and values."
        ))
    })
}

#[derive(Default, Deserialize)]
#[serde(default, rename_all = "camelCase")]
struct Config {
    propose_ms: Option<u64>,
    propose_step_ms: Option<u64>,
    vote_ms: Option<u64>,
    vote_step_ms: Option<u64>,
    status_interval_ms: Option<u64>,
}

impl From<Config> for BftConfig {
    fn from(fields: Config) -> Self {
        let defaults = Self::default();
        Self {
            propose_ms: fields.propose_ms.unwrap_or(defaults.propose_ms),
            propose_step_ms: fields.propose_step_ms.unwrap_or(defaults.propose_step_ms),
            vote_ms: fields.vote_ms.unwrap_or(defaults.vote_ms),
            vote_step_ms: fields.vote_step_ms.unwrap_or(defaults.vote_step_ms),
            status_interval_ms: fields
                .status_interval_ms
                .unwrap_or(defaults.status_interval_ms),
        }
    }
}

#[derive(Deserialize)]
#[serde(tag = "type", rename_all = "camelCase")]
enum Change {
    Add { new: String },
    Remove { old: String },
    Replace { old: String, new: String },
}

impl TryFrom<Change> for MembershipChange {
    type Error = JsError;

    fn try_from(change: Change) -> Result<Self, Self::Error> {
        Ok(match change {
            Change::Add { new } => Self::Add(new.parse()?),
            Change::Remove { old } => Self::Remove(old.parse()?),
            Change::Replace { old, new } => Self::Replace {
                old: old.parse()?,
                new: new.parse()?,
            },
        })
    }
}

#[derive(Deserialize, Serialize)]
struct JsonApproval {
    signer: String,
    signature: Signature,
}

#[derive(Deserialize)]
struct JsonReconfigure {
    epoch: u64,
    change: Change,
    approvals: Vec<JsonApproval>,
}
