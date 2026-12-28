# Architecture

How the crates are put together. For the HotStuff protocol itself — the
voting rules, the 3-chain commit, the safety argument and the v1
limitations — see [`hotstuff-design.md`](hotstuff-design.md).

## Crate layout

```
mistlib-consensus/
├── mistlib-consensus-core    # Raft + HotStuff cores (pure, async-driven, platform-agnostic)
│   ├── src/bft/              # two-vote BFT engine, `bft` feature only
│   └── src/hotstuff/         # chained HotStuff BFT engine, `hotstuff` feature only
├── mistlib-consensus-native  # TokioRuntime + native startup helpers
├── mistlib-consensus-wasm    # WasmRuntime + wasm-bindgen FFI wrappers
└── mistlib-consensus-bench   # measurement harness and an evaluation-only BFT prototype, never published
```

The standard build contains Raft only. HotStuff is compiled when the
`hotstuff` Cargo feature is enabled; everything about it below assumes that
feature. The `bft` feature adds a second, separate BFT engine; see
[below](#bft-engine) and [`bft-engine-design.ja.md`](bft-engine-design.ja.md)
(Japanese). The bench crate runs all engines for the measurements in
[`benchmarks.ja.md`](benchmarks.ja.md) (Japanese). It also has its own in-memory
prototype of the same voting rules, used only where more than 64 nodes vote,
which the `bft` engine does not allow. See [`hotstuff-feature.md`](hotstuff-feature.md) for what the feature
gates and how it affects related repositories.

Both engines follow the same sans-IO pattern. The Raft variants are
described below; the HotStuff counterparts mirror them one-for-one
(`hotstuff/state.rs`, `hotstuff/node.rs`, `hotstuff/transport.rs`,
`hotstuff/storage.rs`, plus `hotstuff/crypto.rs` for signatures).

## 1. Pure state machine (`state.rs`)

`RaftState<S: RaftStorage>` implements the core Raft logic
**synchronously, without async**. It exposes a purely functional
`step(event: Event) -> Vec<Output>` interface over:

- `Event`: `Message` (RPCs from other nodes), `ElectionTimeout`,
  `HeartbeatTimeout`, `ClientPropose`, `AddPeer`/`RemovePeer`
- `Output`: `SendMessage`, `ApplyCommitted`, `BecameLeader`/`BecameFollower`,
  `ResetElectionTimer`/`ResetHeartbeatTimer`, `Proposed`/`ProposeRejected`

Because it never touches I/O or the clock, it can be tested
deterministically without mocks — see the `#[cfg(test)]` unit tests in
`mistlib-consensus-core/src/state.rs` (election majorities, stepping
down on a higher term, log replication and commit advancement,
truncating conflicting entries, refusing votes to candidates with stale
logs). `hotstuff/state.rs` gets the same treatment for the BFT rules
(3-chain commits, lock conflicts, quorum counting, forged-signature
rejection, timeout recovery).

## 2. Transport (`transport.rs`)

The `RaftTransport` trait follows the same
`#[cfg_attr(target_arch = "wasm32", async_trait(?Send))]` pattern as
`mistlib-core`'s `L1Transport` and only requires
`send(&self, to, msg) -> Result<()>`.

- `MistTransport` wraps an `Arc<dyn L1Transport>`, serializes with
  `bincode`, and sends with `DeliveryMethod::ReliableOrdered`. On the
  receive side, feed raw bytes into `handle_incoming(from, bytes)` and
  they reach the `RaftNode` through an internal `mpsc` channel
  (subscribe with `RaftNode::attach_inbound`).
- `mistlib-consensus-wasm::CallbackTransport` delegates actual sending
  to a JavaScript callback.
- The HotStuff twin (`hotstuff/transport.rs`) additionally caps decoded
  message size (`MAX_WIRE_MESSAGE_BYTES`) because it faces explicitly
  untrusted peers.

### Flow control for appends (`state.rs`)

The leader keeps at most one append with entries, one snapshot or one probe
in flight per follower. The wire format has no request IDs, so completion is
read from `match_index`.

- Commands proposed meanwhile wait and go out together once the answer
  arrives. An answer that completes nothing, such as one to a heartbeat,
  never starts another append.
- Heartbeats sent meanwhile carry no entries.
- Without an answer the same range is sent again after 3 heartbeats, or
  twice the time the last exchange took. The pause then grows up to 16
  heartbeats. An answer after 2 silent heartbeats or more triggers it at once.
- A follower that sends `AppendEntriesConflict` is stepped back by that
  message alone. The plain rejection counts only for older peers.

### Entries left by an earlier leader (`state.rs`)

A leader may only count replicas for entries of its own term, so commands of
an earlier term would wait for the next proposal. A new leader whose log goes
beyond its commit index therefore appends one entry of its own, and everything
before it commits with it.

- The entry repeats the current membership. It uses the existing membership
  format, so peers without this change replicate it and also keep it from the
  application. Only versions from before replicated membership would not.
- It never appears in `ApplyCommitted`, but it takes a log index, so the
  indices of commands can skip a number. It may cause a `MembershipChanged`
  that changes nothing.
- Until it commits, membership changes are rejected, as for any uncommitted
  membership entry. Callers retry.
- Only the leader has to be updated for this to work. An older leader still
  waits for the next proposal.
- The entry lists every member. If sending it to all of them takes more than
  16 KiB, the leader first waits 10 heartbeats for a proposal, which makes the
  entry unnecessary. Then it sends about 16 KiB per heartbeat, voters first, so
  that heartbeats are not delayed beyond the election timeout. Above 256 peers,
  which only the `raft-eval-learners` feature allows, it is 64 bytes per peer,
  about as much as the heartbeats take. Peers still waiting for the entry
  already get and apply the inherited commands, but no newer ones.
- A single voter commits the entry as soon as it is added, even if no learner
  answers.
- The entry is left out only if the member list exceeds 1 MiB, the most that
  followers accept. That takes thousands of learners with long names.
- Nothing is added when the whole log is known to be committed, such as in the
  first election of a new cluster.

## 3. Driver loop (`node.rs`)

`RaftNode<S>` drives `RaftState<S>` from an async event loop:

- `AsyncRuntime::spawn` launches three tasks: the event loop itself, the
  election timer, and the heartbeat timer.
- Timer resets are detected with an `AtomicU64` epoch counter rather
  than by cancelling sleeps: a timer that wakes up checks whether the
  epoch moved while it slept. (`HotStuffNode` reuses the same trick for
  its single view timer, whose duration changes per view due to
  exponential backoff.)
- Election timeouts are drawn randomly from
  `election_timeout_min_ms..=election_timeout_max_ms` (default
  150–300 ms); the heartbeat interval defaults to 50 ms.
- All state-machine mutation happens on a single task, so no locking is
  needed for the protocol itself. A single `std::sync::Mutex<Status>`
  serves external read-only accessors like `role()`/`leader_hint()`.

## 4. Storage (`storage.rs`)

The `RaftStorage` trait owns persistence of the term, the vote, and the
log. `MemoryStorage` is a non-durable implementation for tests and
single-process use. The HotStuff counterpart is `BlockStore`
(`hotstuff/storage.rs`), which persists the block tree plus the
safety-critical `last_voted_view` / `locked_qc` / `high_qc` fields.

## BFT engine

`src/bft/` follows the same split, with a stricter contract around storage.

- `bft/engine.rs` is the sans-IO state machine. `step(Input) -> Vec<Effect>`
  is deterministic. The driver must run effects in order, and nothing after an
  `Effect::Persist` may happen before that write is durable.
- `bft/safety.rs` holds the voting record and refuses any signature that could
  contradict an earlier one, independently of the voting rules.
- `bft/node.rs` drives the engine on an `AsyncRuntime`. A failed write stops
  the node for good. `BftNode::committed_from` reads decided commands from the
  store, so slow readers miss nothing.
- `bft/storage.rs` defines `DurableStore`, an atomic key-value store that also
  keeps the signing key. `FileStore` (native) and `IndexedDbStore` (browser)
  implement it.
- `bft/transport.rs` defines `BftTransport` and its `L1Transport` adapter.

It does not go through the `ConsensusNode` facade: commands are accepted on
every node and acknowledged by ID, which `propose` cannot express.

## Native adapter

```rust
let node = mistlib_consensus_native::spawn_native(
    NodeId("a".into()), peers, RaftConfig::default(), transport, MemoryStorage::new(),
);
```

A convenience function that builds a `RaftNode` on
`TokioRuntime::current()` (a handle to the ambient Tokio runtime) and
calls `start()` immediately. HotStuff spawn helpers are not wired into
the native/wasm adapters yet; construct `HotStuffNode` directly.

## WebAssembly adapter

The wasm side implements `AsyncRuntime` with
`wasm_bindgen_futures::spawn_local` + `gloo-timers` (`WasmRuntime`).

The transport deliberately avoids using `mistlib-core`'s `L1Transport`
directly in favor of the JS-callback-based `CallbackTransport`: in wasm
environments the real network implementation (WebSocket / WebRTC /
mistlib's mesh) usually lives on the JS side, and bridging raw bytes is
looser coupling than holding a concrete `L1Transport` in Rust. If
`mistlib-wasm` implements `L1Transport`, integration is a few lines of
JS (or `mistlib-wasm` code) calling `handleIncoming` from its receive
path.

## Integrating with mistlib's `L1Transport`

On native, `MistTransport::new(Arc<dyn L1Transport>)` yields
`(RaftTransport, mpsc::UnboundedReceiver<(NodeId, RaftMessage)>)`. Wire
the receive path by calling
`mist_transport.handle_incoming(&from, &bytes)` from your
`L1Notifier`/message dispatcher, and hand the receiver to
`RaftNode::attach_inbound(rx)`.

```rust
let (transport, inbound_rx) = MistTransport::new(l1_transport);
let node = RaftNode::new(id, peers, config, runtime, Arc::new(transport), storage);
node.attach_inbound(inbound_rx);
node.start();
```

`HotStuffMistTransport` provides the identical shape for HotStuff.

## Tests

- `mistlib-consensus-core`: deterministic unit tests for both pure state
  machines (`state.rs`, `hotstuff/state.rs`), plus mock-transport
  cluster integration tests (`tests/cluster.rs`,
  `tests/cluster_advanced.rs`, `tests/hotstuff_cluster.rs` — leader
  failover/silence, partitions, an end-to-end Ed25519-signed HotStuff
  run, and the mode facade; all `#[cfg(not(target_arch = "wasm32"))]`).
  The `hotstuff_*` tests need `--features hotstuff`; `tests/raft_facade.rs`
  checks the Raft side of the facade with and without it.
- `mistlib-consensus-native`: a smoke test that a single-node cluster
  becomes leader and `propose` succeeds (`tests/smoke.rs`).

## Known deviations from the Raft paper

- `RaftMessage::RequestVoteResponse`/`AppendEntriesResponse` carry
  `voter_id`/`follower_id` fields that are not in the spec sheet's field
  list. `RaftTransport::send` only addresses a destination (`to`) and
  `RaftState` has no way to tell who a response came from (messages are
  assumed to arrive over anonymous point-to-point links), so the sender
  is embedded in the message itself.
- Membership changes are plain `add_peer`/`remove_peer` without joint
  consensus (configuration changes do not go through the log). A
  production deployment should replicate configuration changes as log
  entries; this was deliberately simplified for the current scope. The
  same operator-trusted simplification applies to HotStuff membership.
- `mistlib-consensus-wasm`'s `WasmRuntime::sleep` falls back to a no-op
  `std::future::ready(())` when built for non-wasm32 targets
  (`gloo-timers`' `Timeout` holds a `wasm_bindgen::Closure` and is not
  `Send`, so it cannot satisfy the `Send` bound required by
  `async-trait`'s non-wasm path). `WasmRuntime` is not intended for
  actual use outside wasm32.
