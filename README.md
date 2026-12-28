<div align="center">

# mistlib-consensus

**Replicated state machines for peer-to-peer meshes — built on Raft.**

[![status](https://img.shields.io/badge/status-experimental-orange)](#status)
[![engine](https://img.shields.io/badge/mistlib-v0.7.1-2f6feb)](https://github.com/tik-choco-lab/mistlib)
[![license](https://img.shields.io/badge/license-MPL--2.0-blue)](LICENSE)

English · [日本語](README.ja.md) · [简体中文](README.zh.md)

</div>

---

A peer-to-peer mesh gives every node its own copy of the world, and copies drift. This library
puts an ordered log underneath them: propose a command anywhere, and every node applies the same
commands in the same order.

Built on [mistlib](https://github.com/tik-choco-lab/mistlib)'s runtime and transport
abstractions. Written in Rust, and the core compiles for `wasm32-unknown-unknown` as well as
native, so the same consensus runs in a browser tab and on a server.

| If your peers… | Start with |
| --- | --- |
| May crash but otherwise follow the protocol | [Raft quickstart](#raft-quickstart) |
| May break the protocol, for example by sending conflicting votes | The standard build does not cover this case. Evaluate the optional [`bft` engine](#bft-quickstart). It is experimental and unaudited. |

## When do you need an ordered log?

Suppose peer A renames a shared list to **Today** and peer B renames the same list to **This week**.

- Peer A applies **Today** then **This week** and ends up with **This week**.
- Peer B applies **This week** then **Today** and ends up with **Today**.

If both peers agree to apply **Today** then **This week**, both end up with **This week**. If changing the order of shared actions can change your feature’s result, an ordered log lets peers apply those actions in the same order. See how peers apply a committed command locally in the [Raft quickstart](#raft-quickstart).

### Move a shared item in one committed command

Send one app-defined `MoveItem` command with `ClientPropose`.

```text
Before: Inbox = ["card-7"], Today = []
MoveItem { itemId: "card-7", from: "Inbox", to: "Today" }
After:  Inbox = [], Today = ["card-7"]
```

When handling `ApplyCommitted`, remove the item from the source and append it to the destination in one app state update. Render both lists only after the complete update. The item appears once in **Today** and moves there without briefly disappearing.

### Recover from a stale rename

When handling `ApplyCommitted`, compare the command’s expected revision with the list’s current revision in the app’s deterministic application logic. Each peer makes the same decision from the committed command and current list state. A match changes the title and increments the revision. A mismatch returns a conflict and leaves both unchanged.

1. A and B both see **Inbox** at revision 1. A submits **Today** and B submits **This week**, each expecting revision 1.
2. A’s rename is applied first. It matches revision 1, so the title becomes **Today** at revision 2.
3. Applying B’s committed rename finds revision 2 where it expected revision 1. The list stays **Today** at revision 2. B sees **“The list was renamed to Today.”** The app keeps **This week** in B’s input.
4. If B confirms the retry, submit a new rename to **This week** expecting revision 2. When applied, it matches revision 2 and changes the title to **This week** at revision 3.

### Keep a shared edit’s timestamp consistent

When A proposes renaming **Inbox** to **Today**, read A’s clock once and include the timestamp in the command alongside the title and expected revision. For example, send `{ title: "Today", expectedRevision: 1, editedAtMs: 1700000000000 }` with `ClientPropose`. When each peer handles `ApplyCommitted` and the revision matches, it sets the title, increments the revision, and stores the command’s `editedAtMs` without reading its own clock. Both tabs store **Today**, revision 2, and the same timestamp, so sorting by edit time uses the same value.

### Retry a shared list add

1. When a user adds **Milk**, include a unique operation ID in the command. If the connection drops before confirmation, keep **Milk** in the input and show **Still unconfirmed** with a **Retry** action. On retry, resend the same operation ID and text.
2. When handling `ApplyCommitted`, add the item only the first time its operation ID appears. The matching commit confirms the pending add even if the item was already applied. Save the applied IDs with the list when taking a snapshot so retries after recovery are recognized.
3. If the user intentionally adds **Milk** again, give the new add a fresh operation ID so both items appear.

Run the local example with cached dependencies. It replays two committed adds with the same ID and checks that the list contains one item. It then applies the same text with a fresh ID and checks that the list contains two items. It needs no running peers or external services.

```sh
cargo run --offline --locked -p mistlib-consensus-core --example shared_list_retry
```

### Show loading and empty states on first open

Start the app-owned `listStatus` at `loading`. Set it to `ready` once the app has successfully loaded and installed the initial list state, including a confirmed empty list. Set it to `failed` on load failure. **Retry** sets it back to `loading` and restarts the load. `ApplyCommitted` delivers committed edits to apply. A quiet commit stream gives no information about initial load completion.

| Local fixture (`listStatus`, items) | What the user sees |
| --- | --- |
| `loading`, `[]` | **Loading list…** |
| `ready`, `[]` | **Add the first item** action |
| `ready`, `["Milk"]` | The list showing **Milk** |
| `failed`, `[]` | **Couldn’t load the list** with a **Retry** action |

## Choose a consensus mode

- **Use Raft** (`ConsensusMode::Trusted`) to build your app. It is the only engine in the standard build. It assumes your peers follow the protocol, though some may crash or go offline.
- For untrusted peers, evaluate the separate [`bft` engine](#bft-quickstart). It is experimental, unaudited and off by default.
- **HotStuff is for comparison only.** Despite its name, `ConsensusMode::Untrusted` selects HotStuff. It requires the [`hotstuff` feature](docs/hotstuff-feature.md).

> [!WARNING]
> Experimental and not security-audited. Read [Status](#status) before relying on it.

<a name="raft-quickstart"></a>

## Quickstart: your first Raft commit

Run `cargo run --offline --locked -p mistlib-consensus-core --example raft_first_commit` from the repository root to see all three in-memory nodes apply the same command. See the [example source](mistlib-consensus-core/examples/raft_first_commit.rs).

`--offline` requires Cargo to have the demo's dependencies cached locally. On a fresh checkout, Cargo may report a missing dependency and stop before the demo runs. If that happens, retry the same command with an internet connection, removing only `--offline` and keeping `--locked`. Cargo can then download the missing dependencies and run the demo.

Expect one line per node.

```text
node 1 applied #1 hello
node 2 applied #1 hello
node 3 applied #1 hello
```

**If the first edit stalls across devices:** The three `node … applied` lines confirm that the in-memory Raft nodes committed and applied the command. The demo simulates message delivery within one process.

- **Peer connection unavailable:** Check that both devices can send and receive a message over the app’s transport.
- **Peers connected, edit still pending:** Check that Raft has an elected leader and that a majority of configured voters acknowledge replication of the edit. A two-voter group needs both voters. Look for the edit’s ID in the local `ApplyCommitted` output.

To integrate Raft into your app:

- **Browser:** Start with [`WasmRaftNode`](mistlib-consensus-wasm/src/node.rs), the JavaScript-facing wrapper. Use `setSendCallback` to send messages over your transport and `handleIncoming` to pass received messages to Raft.
- **Native:** Call [`spawn_native`](mistlib-consensus-native/src/spawn.rs) from within your Tokio runtime with your transport and storage. It starts the Raft node immediately.

When a user submits a shared edit, show it as **Pending** and include a unique edit ID in the command bytes you send with `ClientPropose`. `Proposed` confirms that the leader appended the command to its log. Keep the edit pending until the local node emits an `ApplyCommitted` entry with the matching edit ID. Apply that entry locally, then show **Committed**. Each `node … applied` line above represents this transition on the node named in that line. If confirmation takes longer than expected, keep the edit pending and show **Still waiting for confirmation**.

To see the quorum requirement, run `cargo run --offline --locked -p mistlib-consensus-core --example raft_first_commit -- --quorum`. The [example](mistlib-consensus-core/examples/raft_first_commit.rs) shows the elected leader waiting with only one of three members reachable. When a second member reconnects, both reachable nodes apply the same command once.

With Rust installed and the Cargo dependencies cached, run this from the repository root.

```sh
cargo test --offline --locked -p mistlib-consensus-core --lib state::tests::log_replication_and_commit_advance_on_quorum -- --exact
```

Expect `1 passed; 0 failed`. This deterministic test uses simulated replication acknowledgments to verify that Raft advances the commit index and applies a proposed command once a quorum has replicated it.

If Cargo reports `can't checkout` or `no matching package named` in offline mode, a dependency is missing from the local cache and the test hasn't started. Rerun the same command from the repository root in an environment that already has the dependencies in `Cargo.lock` cached.

For browser apps, see [Verify Raft state after a browser reload](#browser-reload).

### Verify Raft catch-up after a peer rejoins

With the same cached dependencies, run this from the repository root.

```sh
cargo test --offline --locked -p mistlib-consensus-core --lib state::tests::returning_follower_applies_missed_commands_in_order -- --exact
```

Expect `1 passed; 0 failed`. The test pauses delivery to one of three peers while the leader and the other follower commit two commands. When delivery resumes, the returning follower emits `ApplyCommitted` for both missed commands in log order. Keep the app in **Syncing** until the returning local peer emits the missed entries through `ApplyCommitted` and the app applies them to its local state. In this walkthrough, applying the second missed command ends **Syncing**. Measure the app’s 60-second reconnection rate separately.

<a name="browser-reload"></a>

### Verify Raft state after a browser reload

`WasmRaftNode` creates fresh `MemoryStorage` for each instance and offers no storage option. After a reload, even with the same node ID, the local log and snapshot are gone and the term and vote reset. A committed rename cannot be replayed from that tab's old memory.

Your app owns the list and its recovery. For example, save the list after applying committed edits to IndexedDB for recovery in the same browser, or load shared state from a service that persists it. Show **Loading** or **Syncing** until the app has restored the list. Show an empty list only after recovery confirms it is empty.

Run this offline check from the repository root with the same cached dependencies. Expect `1 passed; 0 failed`. The test commits and applies a list rename, then recreates the app state and the Raft core with fresh storage as the browser wrapper does. The rename is absent after recreation.

```sh
cargo test --offline --locked -p mistlib-consensus-core --lib state::tests::recreating_raft_with_fresh_memory_storage_loses_committed_command -- --exact
```

<a name="bft-quickstart"></a>

## Optional: try the BFT engine

The `bft` feature adds an engine for meshes whose members may lie. It decides with two rounds of signed votes, keeps its voting record in durable storage, and lets any node submit commands. It is off by default, experimental and not audited, and the patent questions in the [selection document](docs/bft-selection.ja.md) (Japanese) are still open. HotStuff stays available for comparison.

```sh
cargo run --offline --locked -p mistlib-consensus-core --features bft --example bft_first_commit
```

The [example](mistlib-consensus-core/examples/bft_first_commit.rs) runs three of four validators, and all three apply the command.

- **Validators:** at least 4. `n` validators tolerate `floor((n - 1) / 3)` faulty ones. If more are offline, nothing is decided until enough return.
- **Native:** open a `FileStore`, get the validator ID with `open_identity`, then call `spawn_native_bft` from [`mistlib-consensus-native`](mistlib-consensus-native/src/bft.rs). `BftMistTransport` sends over mistlib's `L1Transport`; pass received bytes to `BftNode::handle_incoming`.
- **Browser:** use [`WasmBftStore` and `WasmBftNode`](mistlib-consensus-wasm/src/bft_node.rs). The store is IndexedDB, and only one tab at a time can open it.
- **Storage:** the store holds the signing key and the votes. Never copy it or restore a backup. A device that lost it joins again with a new key.
- **Commands:** `submit` only queues a command. Wait for it in `committed_from(sequence)`, which never skips one. After a restart, submit an unconfirmed `Command` again; it enters the log at most once.

### What has not been verified

The `bft` engine passes its tests, bounded model checks and fault simulations ([record](docs/bft-verification.ja.md), Japanese). These do not cover:

- **Real networks:** separate devices, WebRTC and suspended browser tabs. All measurements come from simulations or a single computer, so the default timeouts are provisional.
- **Proof of safety:** the model checks explore a limited depth with 4 validators and one block height. There is no proof for other sizes, and membership changes are only simulated and unit-tested.
- **Power loss:** restarts are tested, but not a real power cut or storage that wrongly reports a write as finished.
- **Outside review:** no security audit and no expert opinion on the patent questions.

See the [full list](docs/bft-engine-design.ja.md#104-検査できていないこと) (Japanese). Do not use this engine in production.

<a name="hotstuff-quickstart"></a>

## Compare engines with HotStuff

HotStuff is not part of the standard build. The commands and code in this section need the `hotstuff` feature.

In the simulations, [one of four validators going offline](docs/benchmarks.ja.md#42-許容数の停止が続くとき) stopped commits. After [all validators restarted together](docs/benchmarks.ja.md#44-切断分断再起動からの復旧), commits sometimes failed to resume before the 28-second run ended.

Run this from the repository root to see four in-memory validators apply the same command.

```sh
cargo run --offline --locked -p mistlib-consensus-core --features hotstuff --example hotstuff_first_commit
```

The example uses `NoopCrypto` for the local simulation. To test tolerance of one Byzantine fault, use **at least 4 distinct validators**, including the local node.

### Check your HotStuff validator setup

If your first shared action is still waiting for a commit, compare the validator IDs on every peer before debugging transport. For each peer, include its local node ID when comparing sets. HotStuff adds that ID automatically, removes duplicates, and sorts the IDs for leader selection.

- For a four-validator session, configure every peer with the same full list, for example `A, B, C, D`. Each peer uses its own ID as its local node ID. Four distinct validators tolerate one Byzantine fault and require three votes for a quorum.
- If A's configured list omits A, add A explicitly so the full list is easy to compare. A already counts itself, so also check that B, C, and D list A.
- If the sets still differ after including each peer's local ID, replace the differing lists with the agreed full list and restart the affected peers with the corrected configuration.

See the [HotStuff design](docs/hotstuff-design.md#algorithm-chained-event-driven-hotstuff) for the leader and quorum rules.

## From a button click to a shared counter

1. Before accepting clicks, subscribe on each replica. With the [`ConsensusNode` facade](docs/hotstuff-design.md#facade-srcmoders), use `node.subscribe_committed(&runtime)` to receive `CommittedCommand` values in execution order.
2. When the user clicks **+1**, encode the action as UTF-8 bytes for `increment` and pass them to `node.propose(...)` on the current leader. A successful return acknowledges proposal acceptance. Wait for commit before updating the shared counter.
3. When a committed command arrives, decode it, add one to the local replica's counter, and render the new value. In Raft, `ClientPropose` submits the bytes to the state machine and `ApplyCommitted` supplies entries to the driver after commit.

For a pending-state example, include an app-generated action ID in the encoded `increment` command so you can match the committed bytes to the click. Show **Waiting for commit…** immediately, keep the last committed count visible, and prevent repeat clicks for that action. If the UI times out, show **Still unconfirmed** and keep listening. When the matching commit arrives, even after the timeout, apply it and show the updated count and **Saved**. Retry only if you confirm the original action can no longer commit, or if the app deduplicates by action ID and the retry reuses that ID.

- [Native Raft](docs/architecture.md#native-adapter). Start with `spawn_native` and use the returned `RaftNode`'s `propose` and `subscribe_committed()`. Read the bytes from `LogEntry.command`.
- [Browser Raft](docs/architecture.md#webassembly-adapter). Use `WasmRaftNode`, register `onCommitted` to receive committed bytes, and pass a `Uint8Array` to `propose` on the leader.

## Consensus modes

| Mode | Fault model | Engine | Availability |
| --- | --- | --- | --- |
| `ConsensusMode::Trusted` | crash faults (CFT), tolerates `f = floor((n-1)/2)` | Raft | standard build |
| `ConsensusMode::Untrusted` | Byzantine faults (BFT), tolerates `f = floor((n-1)/3)` | chained HotStuff (comparison only) | `hotstuff` feature |

See the [consensus glossary](#consensus-glossary) for terms used in the table and quickstarts.

`floor` rounds down to a whole number. Here, `n` is the total number of Raft nodes or
HotStuff validators in the cluster, including the local node or validator. Three Raft nodes
tolerate one crash fault. Three HotStuff validators tolerate zero Byzantine faults, and four
tolerate one.

For HotStuff this bound covers safety: correct validators never commit different commands. It does
not guarantee progress. This engine commits only when four validators in a row in the leader
rotation are up, so a four-validator cluster stops committing while one is down. See the
[measurements](docs/benchmarks.ja.md) (Japanese).

The `ConsensusNode` facade hides the choice behind one `propose` / `subscribe_committed` API, so
the mode is a construction-time decision rather than something your application code sees.

> [!IMPORTANT]
> The two wire protocols are incompatible. Every node in a cluster must be built in the same mode.

## Consensus glossary

- **Quorum** is the minimum number of distinct participants needed for agreement: a majority in Raft, or `n - f` validators in HotStuff.
- **Term** is a numbered Raft period that starts with an election and can have at most one elected leader.
- **Leader** is the node that proposes new log entries in Raft or new blocks in HotStuff.
- **View** is a numbered HotStuff round with a designated leader.
- **QC (Quorum Certificate)**, called `QuorumCert` in code, holds signed votes from a quorum for the same block and view.
- **3-chain** consists of three directly linked blocks certified by QCs in consecutive views. The oldest block and its uncommitted ancestors can then be committed.
- **`f`** is the maximum number of faulty participants the mode tolerates.

## Install

Not on crates.io — `mistlib-core` is distributed as a git dependency, and crates.io does not
accept those. Depend on this repository directly:

```toml
[dependencies]
mistlib-consensus-core = { git = "https://github.com/tik-choco-lab/mistlib-consensus.git", rev = "<commit>" }
```

No releases are tagged yet, so pin a `rev` if you want a reproducible build. The engine comes
along as a pinned tag of [mistlib](https://github.com/tik-choco-lab/mistlib) — nothing else to
install.

This gives you Raft only. To evaluate HotStuff, enable its feature:

```toml
mistlib-consensus-core = { git = "https://github.com/tik-choco-lab/mistlib-consensus.git", rev = "<commit>", features = ["hotstuff"] }
```

## Usage

```rust
use mistlib_consensus_core::{ConsensusNode, NodeId, RaftConfig, RaftNode, MemoryStorage};

// Trusted mesh — Raft.
let raft = RaftNode::new(
    NodeId("a".into()),
    vec![NodeId("b".into()), NodeId("c".into())],
    RaftConfig::default(),
    runtime,      // Arc<dyn AsyncRuntime>
    transport,    // Arc<dyn RaftTransport>
    MemoryStorage::new(),
);
raft.start();
let node: ConsensusNode<MemoryStorage> = ConsensusNode::trusted(raft);
```

With the `hotstuff` feature enabled, the same facade can wrap a HotStuff node:

```rust
use mistlib_consensus_core::hotstuff::{
    Ed25519Crypto, HotStuffNode, MemoryBlockStore, PacemakerConfig,
};

// Compare chained HotStuff with Ed25519 quorum certificates.
// You supply the signing key and the validator public-key registry;
// distributing those keys is out of scope for this library.
let hs = HotStuffNode::new(
    id, validators, PacemakerConfig::default(),
    runtime.clone(), transport,
    MemoryBlockStore::new(),
    Ed25519Crypto::new(signing_key, registry),
);
hs.start();
let node = ConsensusNode::untrusted(hs);
```

Either way, the rest is the same:

```rust
// Succeeds only on the current leader.
let seq = node.propose(b"command".to_vec()).await?;

// Apply committed commands in order, on every node.
let mut committed = node.subscribe_committed(&runtime);
while let Some(cmd) = committed.recv().await {
    apply(cmd.sequence, &cmd.command);
}
```

## API

| Call | Does |
| --- | --- |
| `propose(bytes)` | Submit a command. Only the leader accepts it; returns its sequence |
| `subscribe_committed(&runtime)` | Stream of `CommittedCommand { sequence, view, command }`, in order |
| `is_leader()` / `leader_hint()` | Whether this node leads, and who it thinks does |
| `add_peer(id)` / `remove_peer(id)` | Change the member set (operator-trusted — see Status) |
| `shutdown()` | Stop the driver tasks |

`sequence` always increases. HotStuff counts from 1 without gaps. In Raft it is the log index, which skips numbers when Raft adds an entry of its own, after a leader change or for a membership change. Do not treat a skipped number as a lost command.

With the `hotstuff` feature, `NoopCrypto` serves comparison tests. It disables
signature checking while keeping HotStuff's deterministic leader rotation. It makes the engine non-Byzantine-tolerant — do not
reach for it to silence a key-distribution problem.

## Configuration

Raft timing — `RaftConfig`:

| Key | Default | Meaning |
| --- | --- | --- |
| `election_timeout_min_ms` | `150` | Lower bound of the randomized election timeout |
| `election_timeout_max_ms` | `300` | Upper bound of the same |
| `heartbeat_interval_ms` | `50` | Leader heartbeat interval; keep it well below the minimum election timeout |

HotStuff pacemaker — `PacemakerConfig` (`hotstuff` feature):

| Key | Default | Meaning |
| --- | --- | --- |
| `base_timeout_ms` | `400` | View timeout, doubled per consecutive timeout until a QC advances the view |
| `max_timeout_ms` | `8000` | Ceiling for that backoff |

Both are latency budgets. Timeouts shorter than a round trip across your mesh cause spurious
leader changes; on a WAN mesh raise them.

## Running on mistlib

On native, `MistTransport` wraps mistlib's `L1Transport` and hands you the receive half to wire
into your dispatcher:

```rust
let (transport, inbound_rx) = MistTransport::new(l1_transport);
let node = RaftNode::new(id, peers, config, runtime, Arc::new(transport), storage);
node.attach_inbound(inbound_rx);
node.start();
```

Call `transport.handle_incoming(&from, &bytes)` from your `L1Notifier`. `HotStuffMistTransport`
has the identical shape.

In the browser the network usually lives on the JS side, so the wasm build takes a send callback
instead:

```js
import init, { WasmRaftNode, initPanicHook } from "./pkg/mistlib_consensus_wasm.js";

await init();
initPanicHook();

const node = new WasmRaftNode("a", JSON.stringify(["b", "c"]), null);
node.setSendCallback((toNodeId, bytes) => mesh.sendTo(toNodeId, bytes));
mesh.onMessage((from, bytes) => node.handleIncoming(from, bytes));
node.onCommitted((bytes) => applyToStateMachine(bytes));
node.start();

const index = await node.propose(new TextEncoder().encode("hello"));
```

## Building from source

```sh
cargo test --workspace                      # Raft only, the standard build
cargo test --workspace --features hotstuff  # with the HotStuff engine
cargo test --workspace --features bft       # with the BFT engine

rustup target add wasm32-unknown-unknown
cd mistlib-consensus-wasm && wasm-pack build --target web --release
```

## Architecture

Raft and the optional HotStuff engine are both sans-IO: a pure state machine with no clock, network or async, wrapped by a
driver that owns the timers and the event loop.

- [`docs/architecture.md`](docs/architecture.md) — crate layout, the four layers, adapters, and
  known deviations from the Raft paper
- [`docs/hotstuff-feature.md`](docs/hotstuff-feature.md) — what the `hotstuff` feature gates,
  migration notes, and the impact on related repositories
- [`docs/bft-selection.ja.md`](docs/bft-selection.ja.md) and
  [`docs/bft-engine-design.ja.md`](docs/bft-engine-design.ja.md) — comparison of BFT protocols and the
  design of the `bft` engine, with what was verified and what is missing (Japanese)
- [`docs/benchmarks.ja.md`](docs/benchmarks.ja.md) — Raft, HotStuff and the `bft` engine
  compared from 4 to 1000 nodes, with and without faults, and how to repeat it. Beyond 64
  nodes, Raft and `bft` run with learners, next to an evaluation prototype where all nodes vote.
  Raft with 300 and 1000 nodes needs an evaluation-only build; the standard limit is 64 learners
  (Japanese)
- [`docs/hotstuff-design.md`](docs/hotstuff-design.md) — HotStuff voting rules, the 3-chain
  commit, safety argument, and v1 limitations

## Status

Experimental. Usable for prototypes and research; not hardened for production. No external
security audit has been done. Specifically:

- **Raft sends each follower one append at a time.** Commands that arrive before the answer go out
  together in the next append, up to 128 of them. Traffic no longer piles up, but a command can wait
  one extra round trip. With four nodes, 25–35 ms one-way delay and 20 commands per second, a command
  took 11 messages and the 99th percentile commit latency was 182 ms. From 80 nodes on, a heavy load
  can outrun a 100 Mbps uplink, which causes elections and can stop commits.
- **HotStuff can stop committing within its fault bound.** It needs four live validators in a row in
  the leader rotation. With four validators, one crash is enough to stop it. Committed commands stay
  consistent.
- **The `bft` engine waits for each crashed proposer.** With the default timeouts and a 25–35 ms
  one-way delay, commits pause for about 3.2 seconds per crashed proposer. Crashed proposers next to
  each other in the rotation add up: about 30 seconds with 5 of 16 validators down.
- **The bundled Raft and HotStuff stores are in-memory.** `MemoryStorage` / `MemoryBlockStore` do not survive a
  restart. For HotStuff this is safety-critical, not merely inconvenient: a replica that forgets
  `last_voted_view` or `locked_qc` can be induced to equivocate after a restart. Production needs
  disk-backed implementations of `RaftStorage` / `BlockStore`.
- **Membership changes are operator-trusted.** `add_peer` / `remove_peer` apply directly rather
  than replicating through the log, and HotStuff has no
  reconfiguration. The `bft` engine agrees on changes through its log.
- **The `bft` engine never deletes decided blocks,** and reads all of them at startup. Checkpoints
  are designed but not implemented.
- **Stored HotStuff history still needs a retention policy.** Missing blocks are fetched with
  bounded requests and validated ancestor batches; pending proposals have count/byte/view limits.
  The block store retains accepted/certified history. Checkpointing and safe history pruning remain
  future work; long catch-up gaps can require repeated ancestor downloads.
- **Quorum certificates are O(n).** A vector of Ed25519 signatures; threshold/BLS aggregation is
  future work.
- **Inbound flow control is partial.** Wire messages are size-capped, but inbound channels are
  unbounded. Per-validator rate limiting covers block-request serving only; general inbound
  per-peer limits and application command admission remain the embedder's responsibility.

The API is not stable and the wire format may change between releases.

## License

[Mozilla Public License 2.0](LICENSE) — the same license as
[mistlib](https://github.com/tik-choco-lab/mistlib), the engine this builds on.
