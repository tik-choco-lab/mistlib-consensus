use async_trait::async_trait;
use js_sys::{Array, Error, Promise, Uint8Array};
use mistlib_consensus_core::bft::{DurableStore, StoreWrite};
use mistlib_consensus_core::{RaftError, Result};
use wasm_bindgen::prelude::*;

#[wasm_bindgen(inline_js = r#"
const records = "records";

function openDatabase(name) {
    return new Promise((resolve, reject) => {
        const request = indexedDB.open(name, 1);
        let blocked = false;
        request.onblocked = () => {
            blocked = true;
            reject(new Error("opening IndexedDB is blocked by another connection"));
        };
        request.onupgradeneeded = () => {
            if (blocked) {
                request.transaction.abort();
                return;
            }
            request.result.createObjectStore(records);
        };
        request.onerror = () => reject(request.error);
        request.onsuccess = () => {
            const db = request.result;
            if (blocked) {
                db.close();
            } else if (!db.objectStoreNames.contains(records)) {
                db.close();
                reject(new Error("the IndexedDB records store is missing"));
            } else {
                resolve(db);
            }
        };
    });
}

export async function bftOpenStore(name) {
    if (typeof globalThis.navigator?.locks?.request !== "function") {
        throw new Error("Web Locks are unavailable (use a supported browser in a secure context)");
    }
    if (!globalThis.indexedDB) {
        throw new Error("IndexedDB is unavailable (check this site's storage permissions)");
    }

    let release;
    const held = new Promise(resolve => { release = resolve; });
    return new Promise((resolve, reject) => {
        const lock = navigator.locks.request(
            `mistlib-bft/indexeddb/${name}`,
            { mode: "exclusive", ifAvailable: true },
            async acquired => {
                if (!acquired) {
                    return new Error(`another tab or node holds the Web Lock for "${name}" (close it before reopening)`);
                }
                let db;
                try {
                    db = await openDatabase(name);
                } catch (error) {
                    return error;
                }
                const state = {
                    db, lock, release,
                    closed: false,
                    disconnected: false,
                    poisoned: false,
                    pending: new Set(),
                    commits: Promise.resolve(),
                };
                db.onclose = () => { state.disconnected = true; };
                resolve(state);
                return held;
            },
        );
        lock.then(error => { if (error !== undefined) reject(error); }, reject);
    });
}

export function bftCloseStore(state) {
    if (!state.closed) {
        state.closed = true;
        state.db.close();
        // The browser lets previously started transactions finish after close().
        Promise.all(state.pending).then(state.release);
    }
    return state.lock;
}

function transact(state, write, run) {
    const done = new Promise((resolve, reject) => {
        if (state.closed) {
            throw new Error("the IndexedDB store was closed (reopen it before retrying)");
        }
        if (state.disconnected) {
            throw new Error("the browser closed the IndexedDB connection (reopen the store)");
        }
        const tx = write
            ? state.db.transaction(records, "readwrite", { durability: "strict" })
            : state.db.transaction(records, "readonly");
        let result;
        let failure;
        tx.onerror = event => { failure ??= event.target.error; };
        tx.onabort = () => reject(failure ?? tx.error ?? new Error("the IndexedDB transaction was aborted"));
        tx.oncomplete = () => failure ? reject(failure) : resolve(result);
        try {
            if (write && tx.durability !== "strict") {
                throw new Error("IndexedDB did not honor strict durability (use a browser that supports it)");
            }
            const store = tx.objectStore(records);
            if (store.keyPath !== null || store.autoIncrement) {
                throw new Error("the IndexedDB records store has an unexpected schema");
            }
            run(store, value => { result = value; }, error => {
                failure = error;
                tx.abort();
            });
        } catch (error) {
            failure = error;
            tx.abort();
        }
    });
    const settled = done.then(() => {}, () => {});
    state.pending.add(settled);
    settled.then(() => state.pending.delete(settled));
    return done;
}

export function bftGetStore(state, key) {
    return transact(state, false, (store, setResult, abort) => {
        // A cursor distinguishes a missing key from a stored undefined value.
        const request = store.openCursor(IDBKeyRange.only(key));
        request.onsuccess = () => {
            const cursor = request.result;
            if (cursor === null) {
                setResult(null);
            } else if (cursor.value instanceof Uint8Array) {
                setResult(cursor.value);
            } else {
                abort(new Error(`the IndexedDB value for "${key}" is damaged`));
            }
        };
    });
}

export function bftCommitStore(state, keys, values) {
    const commit = state.commits.then(async () => {
        if (state.poisoned) {
            throw new Error("the IndexedDB store is poisoned after a failed commit (close and reopen it)");
        }
        try {
            await transact(state, true, store => {
                keys.forEach((key, i) => store.put(values[i], key));
            });
        } catch (error) {
            state.poisoned = true;
            throw error;
        }
    });
    state.commits = commit.catch(() => {});
    return commit;
}
"#)]
extern "C" {
    #[wasm_bindgen(catch, js_name = bftOpenStore)]
    async fn open_store(name: &str) -> std::result::Result<JsValue, JsValue>;
    #[wasm_bindgen(js_name = bftCloseStore)]
    fn close_store(state: &JsValue) -> Promise;
    #[wasm_bindgen(catch, js_name = bftGetStore)]
    async fn get_store(state: &JsValue, key: &str) -> std::result::Result<JsValue, JsValue>;
    #[wasm_bindgen(catch, js_name = bftCommitStore)]
    async fn commit_store(
        state: &JsValue,
        keys: Array,
        values: Array,
    ) -> std::result::Result<(), JsValue>;
}

/// A browser database protected by an exclusive Web Lock.
pub struct IndexedDbStore {
    state: JsValue,
}

impl IndexedDbStore {
    pub async fn open(name: &str) -> Result<Self> {
        let state = open_store(name).await.map_err(storage_error)?;
        Ok(Self { state })
    }

    /// Refuses new operations immediately. The promise resolves once the
    /// outstanding transactions have settled and the Web Lock is released.
    pub fn close(&self) -> Promise {
        close_store(&self.state)
    }
}

impl Drop for IndexedDbStore {
    fn drop(&mut self) {
        let _ = self.close();
    }
}

#[async_trait(?Send)]
impl DurableStore for IndexedDbStore {
    async fn get(&self, key: &str) -> Result<Option<Vec<u8>>> {
        let value = get_store(&self.state, key).await.map_err(storage_error)?;
        if value.is_null() {
            Ok(None)
        } else {
            Ok(Some(Uint8Array::from(value).to_vec()))
        }
    }

    async fn commit(&self, writes: Vec<StoreWrite>) -> Result<()> {
        let keys = Array::new();
        let values = Array::new();
        for StoreWrite { key, value } in writes {
            keys.push(&JsValue::from_str(&key));
            values.push(&Uint8Array::from(value.as_slice()));
        }
        commit_store(&self.state, keys, values)
            .await
            .map_err(storage_error)
    }
}

fn storage_error(value: JsValue) -> RaftError {
    let message = if let Some(error) = value.dyn_ref::<Error>() {
        String::from(error.message())
    } else {
        value.as_string().unwrap_or_else(|| format!("{value:?}"))
    };
    RaftError::Storage(message)
}
