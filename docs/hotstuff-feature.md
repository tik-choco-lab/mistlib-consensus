# The `hotstuff` Cargo feature

Since 2026-12-23 the standard build and standard artifacts contain Raft only.
We keep chained HotStuff and its current commit rule **for comparison only**.
The optional `hotstuff` feature exposes it as `ConsensusMode::Untrusted`.
The Raft API, wire format and timing defaults are unchanged.

For untrusted peers, evaluate the separate [`bft` engine](../README.md#bft-quickstart).
It is experimental, unaudited and off by default. Both engines have
[open patent questions](benchmarks.ja.md#8-残る特許リスク).

In simulations, HotStuff needed four consecutive live leaders to commit.
With [one of four validators offline](benchmarks.ja.md#42-許容数の停止が続くとき),
commits stopped. In a separate [simultaneous restart test](benchmarks.ja.md#44-切断分断再起動からの復旧),
all ten validators restarted together. In two of five runs, they failed to
commit a new command on all ten nodes before the 28-second run ended.

The patent research in [hotstuff-patents.ja.md](hotstuff-patents.ja.md)
(Japanese) suggested separating the engine at the build and distribution level.
This page records a technical separation. It is not a legal conclusion.

## What the feature gates

| Crate | Default build | Added by `hotstuff` |
| --- | --- | --- |
| `mistlib-consensus-core` | Raft, `ConsensusNode<S>`, `ConsensusMode::Trusted`, `CommittedCommand` | the `hotstuff` module, `HotStuffNode`, `ConsensusMode::Untrusted`, `ConsensusNode::untrusted`, and the `ed25519-dalek` and `sha2` dependencies |
| `mistlib-consensus-native` | `spawn_native`, `TokioRuntime`, core re-exports | the core items above, through its re-exports |
| `mistlib-consensus-wasm` | `WasmRaftNode`, `WasmRuntime`, `CallbackTransport` for Raft | `HotStuffTransport` for `CallbackTransport` |
| `mistlib-consensus-bench` (not published) | the harness with Raft | HotStuff and the evaluation-only BFT prototype in the harness. Its separate `bft` feature adds the `bft` engine |

- `sha2` still appears in the default dependency tree because `mistlib-core`
  uses it. `ed25519-dalek` does not.
- `RaftError` keeps every variant in both builds, so existing exhaustive
  matches on it are unaffected. The default build never produces
  `InvalidCertificate`, `InvalidBlock` or `NotValidator`.
- Cargo unifies features. If any crate in a build enables `hotstuff`, every
  crate in that build gets it. Check with
  `cargo tree -e features -i mistlib-consensus-core`.
- `Cargo.lock` lists optional dependencies even when they are not built, so
  `ed25519-dalek` in a lock file does not mean HotStuff is compiled in.

The dependency cleanup made with this change also removed the unused `tracing`
and `bytes` entries from the native crate and the redundant `getrandom` entry
from the wasm crate. The core crate already enables `getrandom`'s `js` feature
on wasm32. In the core crate, `bytes` is now a dev-dependency.

## Build and test both configurations

```sh
# Raft only (default)
cargo build --workspace --locked
cargo test --workspace --locked
cargo check -p mistlib-consensus-wasm --target wasm32-unknown-unknown --locked

# With HotStuff
cargo build --workspace --locked --features hotstuff
cargo test --workspace --locked --features hotstuff
cargo check -p mistlib-consensus-wasm --target wasm32-unknown-unknown --locked --features hotstuff
```

CI runs both sets, and also fails if `ed25519-dalek` enters the default
dependency tree of any of the three crates.

## Migrating

- **You use Raft directly** (`RaftNode`, `RaftState`, `spawn_native`,
  `WasmRaftNode`): nothing to change.
- **You use Raft through `ConsensusNode`**: write the type as
  `ConsensusNode<MemoryStorage>` and drop the two HotStuff type arguments. Keep
  a wildcard arm when matching on `ConsensusNode` or `ConsensusMode`. The same
  source then compiles in both configurations.
- **You use HotStuff**: enable the feature. Existing three-argument
  `ConsensusNode` types and imports keep working.

```toml
mistlib-consensus-core = { git = "https://github.com/tik-choco-lab/mistlib-consensus.git", rev = "<commit>", features = ["hotstuff"] }
```

## Impact on related repositories

Checked on 2026-12-23 by reading the `main` and `develop` manifests of the
repositories in the `tik-choco` and `tik-choco-lab` organizations, and then the
sources of the two that depend on these crates.

| Repository | How it uses this library | Impact |
| --- | --- | --- |
| `tik-choco/mistl` | `core` and `native` as path dependencies on a checkout pinned to `a80f80b` | Raft API only, so no source change is expected. The pin predates this change, so its builds still compile the HotStuff module until the pin moves. Moving it needs a refreshed `Cargo.lock`. `mistl` has its own `ed25519-dalek` dependency, which stays |
| `tik-choco-lab/tc-mistllm` (`cli`) | `core` and `native` as path dependencies. `.env.example` tracks `main` | Raft API only, so no source change is expected. It picks this up once the change reaches `main`; refresh `cli/Cargo.lock` then |
| `tik-choco-lab/tc-mistllm` (`cli/experiments/scheduler_poc`) | `core`, pure Raft state machine | Same as above |
| `tik-choco-lab/mistl-os` | Pins the `mistl` and `mistlib-consensus` commits together | Follows `mistl`'s pin. No separate change |
| `tik-choco-lab/mistlib`, `mistlib-dev` | None. This library depends on `mistlib-core`, not the reverse | None |
| `tik-choco-lab/protocol` | Documents the serialized `RaftMessage` as an opaque payload | None. The Raft wire format is unchanged |

Git history and artifacts built from earlier commits still contain HotStuff.
