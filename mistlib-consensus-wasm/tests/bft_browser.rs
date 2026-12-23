#![cfg(all(target_arch = "wasm32", feature = "bft"))]

use gloo_timers::future::TimeoutFuture;
use js_sys::{Function, Uint8Array};
use mistlib_consensus_core::bft::{DurableStore, StoreWrite};
use mistlib_consensus_wasm::{IndexedDbStore, WasmBftNode, WasmBftStore};
use std::{cell::RefCell, rc::Rc};
use tokio::sync::mpsc;
use wasm_bindgen::prelude::*;
use wasm_bindgen_test::*;

wasm_bindgen_test_configure!(run_in_browser);

#[wasm_bindgen(inline_js = r#"
export function failPutForKey(key) {
    const prototype = IDBObjectStore.prototype;
    const put = prototype.put;
    prototype.put = function(value, recordKey) {
        if (recordKey === key) {
            throw new DOMException("injected write failure", "QuotaExceededError");
        }
        return put.call(this, value, recordKey);
    };
    return () => { prototype.put = put; };
}

export async function damageRecord(name, key) {
    const db = await new Promise((resolve, reject) => {
        const request = indexedDB.open(name);
        request.onsuccess = () => resolve(request.result);
        request.onerror = () => reject(request.error);
    });
    try {
        await new Promise((resolve, reject) => {
            const tx = db.transaction("records", "readwrite");
            tx.oncomplete = resolve;
            tx.onabort = () => reject(tx.error);
            tx.objectStore("records").put(undefined, key);
        });
    } finally {
        db.close();
    }
}
"#)]
extern "C" {
    #[wasm_bindgen(js_name = failPutForKey)]
    fn fail_put_for_key(key: &str) -> Function;
    #[wasm_bindgen(catch, js_name = damageRecord)]
    async fn damage_record(name: &str, key: &str) -> Result<(), JsValue>;
}

fn database_name(label: &str) -> String {
    format!(
        "mistlib-bft-test/{label}/{}-{}",
        js_sys::Date::now(),
        js_sys::Math::random()
    )
}

fn write(key: &str, value: u8) -> StoreWrite {
    StoreWrite {
        key: key.into(),
        value: vec![value],
    }
}

#[wasm_bindgen_test]
async fn indexeddb_atomic_persistent_and_exclusive() {
    let name = database_name("store");
    let store = IndexedDbStore::open(&name).await.unwrap();
    let Err(locked) = IndexedDbStore::open(&name).await else {
        panic!("a second open acquired the database lock");
    };
    assert!(locked.to_string().contains("Web Lock"));
    assert_eq!(store.get("missing").await.unwrap(), None);

    store
        .commit(vec![write("a", 1), write("b", 2)])
        .await
        .unwrap();
    assert_eq!(store.get("a").await.unwrap(), Some(vec![1]));
    assert_eq!(store.get("b").await.unwrap(), Some(vec![2]));

    let failing_key = format!("{name}/fail");
    let restore = fail_put_for_key(&failing_key);
    let failure = store
        .commit(vec![write("a", 3), write(&failing_key, 4)])
        .await;
    restore.call0(&JsValue::NULL).unwrap();
    assert!(failure
        .unwrap_err()
        .to_string()
        .contains("injected write failure"));
    assert_eq!(store.get("a").await.unwrap(), Some(vec![1]));
    assert_eq!(store.get(&failing_key).await.unwrap(), None);
    assert!(store
        .commit(vec![write("b", 5)])
        .await
        .unwrap_err()
        .to_string()
        .contains("poisoned"));

    store.close().await.unwrap();
    assert!(store.commit(vec![write("a", 6)]).await.is_err());

    let reopened = IndexedDbStore::open(&name).await.unwrap();
    assert_eq!(reopened.get("a").await.unwrap(), Some(vec![1]));
    assert_eq!(reopened.get("b").await.unwrap(), Some(vec![2]));
    reopened.commit(vec![write("b", 7)]).await.unwrap();
    reopened.close().await.unwrap();
    assert!(reopened
        .commit(vec![write("a", 8)])
        .await
        .unwrap_err()
        .to_string()
        .contains("closed"));

    damage_record(&name, "b").await.unwrap();
    let damaged = IndexedDbStore::open(&name).await.unwrap();
    assert!(damaged
        .get("b")
        .await
        .unwrap_err()
        .to_string()
        .contains("damaged"));
    damaged.close().await.unwrap();
}

const MEMBERS: usize = 4;
const CONFIG: &str =
    r#"{"proposeMs":250,"proposeStepMs":60,"voteMs":100,"voteStepMs":30,"statusIntervalMs":40}"#;

type Routes = Rc<RefCell<Vec<(String, Rc<WasmBftNode>)>>>;
type SendCallback = Closure<dyn FnMut(String, Uint8Array)>;
type CommitCallback = Closure<dyn FnMut(f64, String, Uint8Array)>;
type Decision = (f64, String, Vec<u8>);

async fn open_stores(names: &[String]) -> (Vec<WasmBftStore>, Vec<String>) {
    let mut stores = Vec::new();
    let mut ids = Vec::new();
    for name in names {
        let store = WasmBftStore::open(name.clone()).await.unwrap();
        ids.push(store.validator_id().await);
        stores.push(store);
    }
    (stores, ids)
}

async fn start_nodes(
    stores: &[WasmBftStore],
    ids: &[String],
    cluster: &str,
) -> (Routes, Vec<SendCallback>) {
    let routes: Routes = Rc::default();
    let mut callbacks = Vec::new();
    for (store, source) in stores.iter().zip(ids) {
        let router = Rc::downgrade(&routes);
        let from = source.clone();
        let send = SendCallback::new(move |to: String, bytes: Uint8Array| {
            let Some(router) = router.upgrade() else {
                return;
            };
            let target = router
                .borrow()
                .iter()
                .find(|(id, _)| id == &to)
                .map(|(_, node)| node.clone())
                .unwrap();
            target
                .handle_incoming(from.clone(), &bytes.to_vec())
                .unwrap();
        });
        let node = WasmBftNode::start(
            store,
            cluster.into(),
            serde_json::to_string(ids).unwrap(),
            send.as_ref().unchecked_ref::<Function>().clone(),
            Some(CONFIG.into()),
        )
        .await
        .unwrap();
        routes.borrow_mut().push((source.clone(), Rc::new(node)));
        callbacks.push(send);
    }
    for (local, node) in routes.borrow().iter() {
        for remote in ids.iter().filter(|remote| *remote != local) {
            node.connect(remote.clone()).unwrap();
        }
    }
    (routes, callbacks)
}

struct Subscription {
    receiver: mpsc::UnboundedReceiver<Decision>,
    done: js_sys::Promise,
    _callback: CommitCallback,
}

fn subscribe(nodes: &Routes) -> Vec<Subscription> {
    nodes
        .borrow()
        .iter()
        .map(|(_, node)| {
            let (sender, receiver) = mpsc::unbounded_channel();
            let callback = CommitCallback::new(move |sequence, id, bytes: Uint8Array| {
                sender.send((sequence, id, bytes.to_vec())).unwrap();
            });
            let done = node
                .on_committed(1.0, callback.as_ref().unchecked_ref::<Function>().clone())
                .unwrap();
            Subscription {
                receiver,
                done,
                _callback: callback,
            }
        })
        .collect()
}

async fn expect_decisions(subscriptions: &mut [Subscription], expected: &Decision) {
    let check = async {
        for subscription in subscriptions {
            let actual = subscription.receiver.recv().await.unwrap();
            assert_eq!(&actual, expected);
        }
    };
    tokio::select! {
        () = check => {},
        () = TimeoutFuture::new(20_000) => panic!("timed out waiting for all four decisions"),
    }
}

async fn stop_nodes(nodes: &Routes, subscriptions: Vec<Subscription>, stores: &[WasmBftStore]) {
    let shutdowns: Vec<_> = nodes
        .borrow()
        .iter()
        .map(|(_, node)| node.shutdown())
        .collect();
    let closes: Vec<_> = stores.iter().map(WasmBftStore::close).collect();
    for shutdown in shutdowns {
        shutdown.await.unwrap();
    }
    for subscription in subscriptions {
        subscription.done.await.unwrap();
    }
    for close in closes {
        close.await.unwrap();
    }
}

#[wasm_bindgen_test]
async fn four_nodes_commit_replay_and_continue_after_restart() {
    let cluster = database_name("cluster");
    let names: Vec<_> = (0..MEMBERS)
        .map(|index| format!("{cluster}/{index}"))
        .collect();
    let (stores, ids) = open_stores(&names).await;
    let (nodes, _sends) = start_nodes(&stores, &ids, &cluster).await;
    let mut subscriptions = subscribe(&nodes);
    let data = b"before restart".to_vec();
    let nonce = vec![42; 16];
    let node = nodes.borrow()[0].1.clone();
    let id = node
        .submit_with_nonce(nonce.clone(), data.clone())
        .await
        .unwrap();
    let first = (1.0, id, data);
    expect_decisions(&mut subscriptions, &first).await;
    stop_nodes(&nodes, subscriptions, &stores).await;

    let (stores, reopened_ids) = open_stores(&names).await;
    assert_eq!(reopened_ids, ids);
    let (nodes, _sends) = start_nodes(&stores, &reopened_ids, &cluster).await;
    let mut subscriptions = subscribe(&nodes);
    expect_decisions(&mut subscriptions, &first).await;
    let node = nodes.borrow()[1].1.clone();
    let retry = node
        .submit_with_nonce(nonce, first.2.clone())
        .await
        .unwrap();
    assert_eq!(retry, first.1);
    let data = b"after restart".to_vec();
    let id = node.submit(data.clone()).await.unwrap();
    expect_decisions(&mut subscriptions, &(2.0, id, data)).await;
    for (_, node) in nodes.borrow().iter() {
        let status: serde_json::Value = serde_json::from_str(&node.status()).unwrap();
        assert_eq!(status["lastSequence"], 2);
        assert_eq!(status["isValidator"], true);
        assert!(status["halted"].is_null());
    }
    stop_nodes(&nodes, subscriptions, &stores).await;
}
