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

CI runs both sets and checks the default dependency trees of all four crates
(core, native, wasm and bench) on both `x86_64-unknown-linux-gnu` and
`wasm32-unknown-unknown`. It fails if any tree includes `ed25519-dalek`.

## Check the build artifacts

CI looks at dependency trees only. This script also inspects what was built:

```sh
mistlib-consensus-core/default-build-check.sh OUTPUT_DIR
```

It builds the native and WASM crates in release mode, with the default features
and with `--features hotstuff`, each in its own empty target directory. It also
repeats the CI check of all four default dependency trees. It writes
`default.log` and `hotstuff.log` to `OUTPUT_DIR` and exits with 0 only if the
default builds lack the HotStuff engine and the `hotstuff` builds contain it.

The verdict comes from the core crate's `.d` file (compiled sources), its
`.rlib` (module names) and whether `ed25519-dalek` was built. **The final `.wasm`
cannot tell the builds apart:** the Raft-only web API leaves the HotStuff
functions unused, so neither `.wasm` contains their names.

Output recorded on 2026-12-29 (JST) at `3cffb78`; both configurations passed:

- [default.log](default-build-check/2026-12-29/default.log): engine absent on native and WASM
- [hotstuff.log](default-build-check/2026-12-29/hotstuff.log): engine present on native and WASM

## Default build verification at `26a456e`

Checked on 2026-12-28, before merging the separation into `main`. **Neither
default build contained the HotStuff engine.** The same release builds with
`--features hotstuff` show that the check detects it.

| Release build | `.d` lines naming `src/hotstuff/` | HotStuff module names in the core `.rlib` | `ed25519-dalek` built |
| --- | --- | --- | --- |
| Native, default | 0 | 0 | no |
| Native, `hotstuff` | 11 | 104 | yes |
| WASM, default | 0 | 0 | no |
| WASM, `hotstuff` | 11 | 123 | yes |

- "Native" is `mistlib-consensus-native` on `x86_64-unknown-linux-gnu`. "WASM" is
  `mistlib-consensus-wasm` on `wasm32-unknown-unknown`. Both used Rust 1.94.0 and
  `cargo build --locked --release`, each in its own empty target directory.
- The module names are matches of `8hotstuff[0-9]*[a-z_]*` in the `.rlib`.
- The default dependency trees listed no `hotstuff` or `bft` feature and no `ed25519-dalek`.
- `cargo build --workspace --locked` and `cargo test --workspace --locked` passed.
- [CI run 52063766169](https://github.com/tik-choco-lab/mistlib-consensus/actions/runs/52063766169)
  passed on the same commit, including its dependency-tree check of all four crates.

The web package from `wasm-pack` was not rebuilt this time; see the earlier check below.

## Default build verification at `e822c66`

**2/2 builds passed.** Both default builds excluded the HotStuff engine.
At the time of the check, `main` still compiled HotStuff by default.

| Build | Default dependency tree | Release artifacts |
| --- | --- | --- |
| Native | No `hotstuff` feature or `ed25519-dalek` | The core `.d` file listed no sources under `src/hotstuff/`, and the core `.rlib` contained no HotStuff implementation. |
| WASM | No `hotstuff` feature or `ed25519-dalek` | The wasm32 core `.d` and `.rlib` showed the same exclusions. The web package exposed only Raft. |

To reproduce from the workspace root, use a fresh Cargo target directory
and leave the default features unchanged.

```sh
export CARGO_TARGET_DIR="$(mktemp -d)"
cargo tree --locked -p mistlib-consensus-native -e normal,features
cargo build --locked --release -p mistlib-consensus-native
cargo tree --locked -p mistlib-consensus-wasm --target wasm32-unknown-unknown -e normal,features
(cd mistlib-consensus-wasm && wasm-pack build --target web --release -- --locked)
```

Check the source paths in `mistlib_consensus_core-*.d` and the module names
in `libmistlib_consensus_core-*.rlib` under `release/deps` and
`wasm32-unknown-unknown/release/deps` in the target directory. For comparison,
repeat in a fresh directory with `--features hotstuff` passed to Cargo.
The final `.wasm` alone cannot distinguish the builds because the Raft-only
web API leaves HotStuff functions unused even with the feature enabled.

The word `HotStuff` remains in the `RaftError::MessageDecode` error message
about a possible consensus-mode mismatch. A string match alone therefore
does not show that the engine was compiled.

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
