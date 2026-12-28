<div align="center">

# mistlib-consensus

**面向点对点网格的复制状态机 —— 基于 Raft。**

[![status](https://img.shields.io/badge/status-experimental-orange)](#状态)
[![engine](https://img.shields.io/badge/mistlib-v0.7.1-2f6feb)](https://github.com/tik-choco-lab/mistlib)
[![license](https://img.shields.io/badge/license-MPL--2.0-blue)](LICENSE)

[English](README.md) · [日本語](README.ja.md) · 简体中文

</div>

---

在点对点网格中，每个节点都持有世界的一份副本，而副本终将产生分歧。本库在其下铺设一条有序日志：
在任意节点提交命令，所有节点都会以相同顺序应用相同的命令。

构建在 [mistlib](https://github.com/tik-choco-lab/mistlib) 的运行时与传输抽象之上。使用 Rust
编写，核心除原生目标外还可编译到 `wasm32-unknown-unknown`，因此同一套共识既能跑在浏览器标签页
里，也能跑在服务器上。

| 节点可能出现的故障 | 入门示例 |
| --- | --- |
| 可能崩溃，但在正常运行时遵循协议 | [Raft 快速入门](#raft-quickstart) |
| 可能违反协议，例如发送相互矛盾的投票 | 标准构建不支持这种情况。可评估可选的 [`bft` 引擎](#bft-quickstart)，该引擎仍处于实验阶段，未经审计。 |

## 什么时候需要有序日志？

假设节点 A 把一个共享列表改名为 **今天**，节点 B 把同一个列表改名为 **本周**。

- 节点 A 先应用 **今天**，再应用 **本周**，最终名称是 **本周**。
- 节点 B 先应用 **本周**，再应用 **今天**，最终名称是 **今天**。

如果两个节点都同意先应用 **今天**，再应用 **本周**，最终名称就都是 **本周**。如果共享操作的执行顺序会影响功能的结果，有序日志可以让各节点按同一顺序应用这些操作。通过 [Raft 快速入门](#raft-quickstart)，可以在本地看到各节点如何应用已提交的命令。

### 用一条已提交的命令移动共享条目

通过 `ClientPropose` 发送一条由应用定义的 `MoveItem` 命令。

```text
Before: Inbox = ["card-7"], Today = []
MoveItem { itemId: "card-7", from: "Inbox", to: "Today" }
After:  Inbox = [], Today = ["card-7"]
```

处理 `ApplyCommitted` 时，在一次应用状态更新中从源列表移除条目，并将其追加到目标列表末尾。等整个更新完成后再渲染两个列表。条目会直接移到 **Today**，只出现一次，途中也不会短暂消失。

### 处理基于旧版本的重命名冲突

处理 `ApplyCommitted` 时，由应用通过确定性的逻辑比较命令的预期修订号和列表的当前修订号。各节点根据已提交的命令和列表当前状态作出相同的判断。修订号匹配时更新名称，并将修订号加一。修订号不匹配时返回冲突，保留当前名称和修订号。

1. A 和 B 都看到修订号为 1 的 **收件箱**。A 提交改名为 **今天**，B 提交改名为 **本周**，两条命令的预期修订号都是 1。
2. 先应用 A 的重命名。修订号 1 匹配，列表名称变为 **今天**，修订号变为 2。
3. 应用 B 已提交的重命名时，预期修订号为 1，但当前修订号为 2。列表名称仍为 **今天**，修订号仍为 2。应用向 B 显示 **“列表已改名为‘今天’。”**，并在输入框中保留 **本周**。
4. 如果 B 确认重试，就提交一条新的重命名命令，将列表改名为 **本周**，预期修订号为 2。应用时修订号 2 匹配，列表名称变为 **本周**，修订号变为 3。

### 保持共享编辑的时间戳一致

A 提议将 **Inbox** 重命名为 **Today** 时，只读取一次 A 的本地时钟，并将时间戳与名称、预期修订号一起放入命令。例如，通过 `ClientPropose` 发送 `{ title: "Today", expectedRevision: 1, editedAtMs: 1700000000000 }`。每个对等节点处理 `ApplyCommitted` 时，如果修订号匹配，就更新名称、将修订号加一，并保存命令中的 `editedAtMs`，无需读取自己的时钟。两个标签页都会保存 **Today**、修订号 2 和同一个时间戳，因此按编辑时间排序时会使用相同的值。

### 重试向共享列表添加条目

1. 用户添加 **牛奶** 时，在命令中包含唯一的操作 ID。如果在收到确认前断开连接，在输入框中保留 **牛奶**，显示 **尚未确认** 和 **重试** 按钮。重试时重新发送相同的操作 ID 和文本。
2. 处理 `ApplyCommitted` 时，仅在操作 ID 首次出现时添加条目。即使条目已应用，匹配的提交也能确认待处理的添加。创建快照时，将已应用的操作 ID 和列表一起保存，以便恢复后识别重试。
3. 如果用户有意再次添加 **牛奶**，为这次添加分配新的操作 ID，这样列表中就会显示两个条目。

依赖项已缓存时，可在本地运行以下示例。它重放两条操作 ID 相同的已提交添加命令，确认列表中只有一个条目，再用新的 ID 添加相同的文本，确认列表中有两个条目。示例无需运行对端节点或访问外部服务。

```sh
cargo run --offline --locked -p mistlib-consensus-core --example shared_list_retry
```

### 区分首次打开时的加载中状态和空列表

将应用管理的 `listStatus` 初始化为 `loading`。应用成功加载并应用列表的初始状态后，将其设为 `ready`，其中也包括已确认列表为空的情况。加载失败时将其设为 `failed`。选择 **重试** 后，将状态切回 `loading` 并重新加载。`ApplyCommitted` 提供待应用的已提交编辑。没有新的提交输出时，无法据此判断初始加载是否完成。

| 本地测试数据（`listStatus`、条目） | 用户看到的内容 |
| --- | --- |
| `loading`、`[]` | **正在加载列表…** |
| `ready`、`[]` | **添加第一项** 按钮 |
| `ready`、`["牛奶"]` | 显示 **牛奶** 的列表 |
| `failed`、`[]` | **无法加载列表** 和 **重试** 按钮 |

## 如何选择共识模式

- 开发应用时请使用 **Raft**（`ConsensusMode::Trusted`）。它是标准构建中唯一的引擎，前提是对等节点遵循协议，但允许部分节点崩溃或离线。
- 如果对等节点不可信，请评估独立的 [`bft` 引擎](#bft-quickstart)。该引擎仍处于实验阶段，未经审计，默认关闭。
- **HotStuff 仅用于对比评估。** `ConsensusMode::Untrusted` 选择的是 HotStuff，需要启用 [`hotstuff` feature](docs/hotstuff-feature.md)。

> [!WARNING]
> 本项目属实验性质，未经过安全审计。在依赖它之前，请先阅读[状态](#状态)。

<a name="raft-quickstart"></a>

## 快速入门：在 Raft 中提交第一条命令

在仓库根目录运行 `cargo run --offline --locked -p mistlib-consensus-core --example raft_first_commit`，即可看到三个内存节点应用同一条命令。参见[示例源码](mistlib-consensus-core/examples/raft_first_commit.rs)。

`--offline` 要求 Cargo 已在本地缓存演示所需的依赖。刚检出仓库时，如果缺少依赖，Cargo 可能会在演示启动前报错并退出。遇到这种情况，请在联网时仅移除 `--offline`，保留 `--locked`，然后重新运行同一条命令。Cargo 会下载缺少的依赖并运行演示。

每个节点会输出一行。

```text
node 1 applied #1 hello
node 2 applied #1 hello
node 3 applied #1 hello
```

**首次跨设备编辑迟迟未生效时：** 三行 `node … applied` 表示内存中的 Raft 节点已提交并应用该命令。演示在单个进程内模拟消息传递。

- **对端无法连接：** 检查两台设备能否通过应用的传输层互相发送和接收消息。
- **对端已连接，但编辑仍待提交：** 检查 Raft 是否已选出领导者，以及配置中的多数投票成员是否已确认复制该编辑。若只有两个投票成员，则两者都必须确认。检查本地的 `ApplyCommitted` 输出中是否包含该编辑的 ID。

要将 Raft 集成到应用中，可以从以下 API 入手。

- **浏览器：**使用面向 JavaScript 的 [`WasmRaftNode`](mistlib-consensus-wasm/src/node.rs)。通过 `setSendCallback` 接入应用的传输层来发送消息，再用 `handleIncoming` 将收到的消息交给 Raft。
- **原生：**在 Tokio 运行时中调用 [`spawn_native`](mistlib-consensus-native/src/spawn.rs)，传入应用的传输层和存储。该函数会立即启动 Raft 节点。

用户提交共享编辑时，显示 **待提交**，并在通过 `ClientPropose` 发送的命令字节中包含唯一的编辑 ID。`Proposed` 表示领导者已将命令追加到日志中。保持待提交状态，直到本地节点通过 `ApplyCommitted` 输出编辑 ID 匹配的条目。先在本地应用该条目，再显示 **已提交**。上面的每一行 `node … applied` 都对应于该行所示节点上的这次状态转换。如果确认时间超出预期，保持待提交状态并显示 **仍在等待确认**。

要查看提交所需的多数派条件，请运行 `cargo run --offline --locked -p mistlib-consensus-core --example raft_first_commit -- --quorum`。在这个[示例](mistlib-consensus-core/examples/raft_first_commit.rs)中，三个成员中只有已选出的领导者可用时，命令不会被应用。第二个成员恢复连接后，两个可用节点各应用一次同一条命令。

安装 Rust 并确保 Cargo 依赖已缓存，然后在仓库根目录运行以下命令。

```sh
cargo test --offline --locked -p mistlib-consensus-core --lib state::tests::log_replication_and_commit_advance_on_quorum -- --exact
```

成功时会显示 `1 passed; 0 failed`。这个确定性测试模拟复制确认，验证 Raft 在命令复制到法定多数后推进提交索引并应用该命令。

如果 Cargo 在离线模式下报告 `can't checkout` 或 `no matching package named`，说明本地缓存缺少依赖，测试尚未开始。请在已缓存 `Cargo.lock` 中所列依赖的环境中，从仓库根目录重新运行同一条命令。

对于浏览器应用，请参阅[验证浏览器重新加载后的 Raft 状态](#browser-reload)。

### 验证 Raft 对等节点重新加入后能否追上进度

使用相同的缓存依赖，在仓库根目录运行以下命令。

```sh
cargo test --offline --locked -p mistlib-consensus-core --lib state::tests::returning_follower_applies_missed_commands_in_order -- --exact
```

成功时会显示 `1 passed; 0 failed`。测试暂停向三个节点中的一个投递消息，领导者和另一跟随者在此期间提交两条命令。恢复投递后，重新加入的跟随者通过 `ApplyCommitted` 按日志顺序输出这两条错过的命令。应用应保持 **正在同步** 状态，直到重新连接的本地节点通过 `ApplyCommitted` 输出错过的条目，并且应用已将这些条目应用到本地状态。在本例中，应用第二条错过的命令后即可结束 **正在同步** 状态。应用在 60 秒内成功重连的比例需要单独测量。

<a name="browser-reload"></a>

### 验证浏览器重新加载后的 Raft 状态

`WasmRaftNode` 为每个实例新建 `MemoryStorage`，且无法指定其他存储。重新加载后，即使使用相同的节点 ID，本地日志和快照也会丢失，任期和投票也会重置。已提交的重命名操作无法从该标签页先前的内存中重放。

应用负责管理和恢复列表。例如，应用可以在应用已提交的编辑后将列表保存到 IndexedDB，以便在同一浏览器中恢复，也可以从持久保存共享状态的服务加载列表。恢复完成前显示 **正在加载** 或 **正在同步**。只有恢复结果确认列表为空时，才显示空列表。

使用同一份依赖缓存，在仓库根目录运行以下离线测试。预期结果为 `1 passed; 0 failed`。测试先提交并应用一次列表重命名，再重建应用状态，并像浏览器封装一样使用新建的存储初始化 Raft 核心。重建后的状态没有恢复这次重命名。

```sh
cargo test --offline --locked -p mistlib-consensus-core --lib state::tests::recreating_raft_with_fresh_memory_storage_loses_committed_command -- --exact
```

<a name="bft-quickstart"></a>

## 可选：试用 BFT 引擎

`bft` feature 提供一个面向可能存在恶意成员的网格的引擎。它通过两轮签名投票做出决定，把投票记录持久化，并允许任何节点提交命令。它默认关闭，仍属实验性质，未经外部审计；[选型文档](docs/bft-selection.ja.md)（日文）中的专利问题也尚未确认。HotStuff 继续保留，用于比较。

```sh
cargo run --offline --locked -p mistlib-consensus-core --features bft --example bft_first_commit
```

[此示例](mistlib-consensus-core/examples/bft_first_commit.rs)运行四个验证者中的三个，三者都会应用同一条命令。

- **验证者：** 至少 4 个。`n` 个验证者可容忍 `floor((n - 1) / 3)` 个故障。离线数量超过该值时，会停止提交，直到有足够的验证者恢复。
- **Native：** 打开 `FileStore`，用 `open_identity` 取得验证者 ID，再调用 [`mistlib-consensus-native`](mistlib-consensus-native/src/bft.rs) 的 `spawn_native_bft`。`BftMistTransport` 通过 mistlib 的 `L1Transport` 发送；收到的字节交给 `BftNode::handle_incoming`。
- **浏览器：** 使用 [`WasmBftStore` 和 `WasmBftNode`](mistlib-consensus-wasm/src/bft_node.rs)。数据存放在 IndexedDB 中，同一时间只有一个标签页能打开它。
- **存储：** 其中包含签名密钥和投票记录。请勿复制，也不要从备份恢复。丢失存储的设备需要用新密钥重新加入。
- **命令：** `submit` 只是把命令放入队列。请通过 `committed_from(sequence)` 接收已提交的命令，它不会遗漏。重启前未确认的 `Command` 可以原样重新提交，最多只会进入日志一次。

### 尚未验证的范围

`bft` 引擎已通过测试、有限范围的模型检查和故障模拟（[验证记录](docs/bft-verification.ja.md)，日文）。以下内容尚未验证：

- **真实网络：** 不同设备之间、WebRTC，以及被挂起的浏览器标签页。所有测量都来自模拟或单台计算机，因此默认超时只是暂定值。
- **安全性证明：** 模型检查只覆盖 4 个验证者、一个区块高度和有限的深度。其他规模没有证明，成员变更只经过模拟和单元测试。
- **断电：** 测试过重启，但没有测试真实断电，也没有测试会谎报写入完成的存储。
- **外部审查：** 未经安全审计，专利问题也没有专家意见。

完整列表见[设计文档](docs/bft-engine-design.ja.md#104-検査できていないこと)（日文）。请勿在生产环境中使用此引擎。

<a name="hotstuff-quickstart"></a>

## 试用 HotStuff 进行对比评估

HotStuff 不包含在标准构建中。本节的命令和代码需要启用 `hotstuff` feature。

在模拟中，[4 个验证者中有 1 个停机](docs/benchmarks.ja.md#42-許容数の停止が続くとき)就会导致提交停止。[所有验证者同时重启](docs/benchmarks.ja.md#44-切断分断再起動からの復旧)后，有时直到 28 秒的测量结束也未恢复提交。

在仓库根目录运行以下命令，即可看到四个内存验证者应用同一条命令。

```sh
cargo run --offline --locked -p mistlib-consensus-core --features hotstuff --example hotstuff_first_commit
```

此示例使用 `NoopCrypto` 进行本地模拟。要测试能否容忍 1 个拜占庭故障，需要**至少 4 个不同的验证者**，包括本地节点。

### 检查 HotStuff 验证者配置

如果第一次共享操作一直在等待提交，请先比较所有对等节点上的验证者 ID，再排查传输层。比较集合时，把每个对等节点自己的本地节点 ID 算进去。HotStuff 会自动加入这个 ID、去重，并按排序后的 ID 选出领导者。

- 对于四验证者会话，每个对等节点都配置同一份完整列表，例如 `A, B, C, D`，并使用自己的 ID 作为本地节点 ID。四个不同的验证者可容忍一个拜占庭故障，法定人数需要三票。
- 如果 A 的配置列表漏掉了 A，请显式补上 A，方便比较完整列表。A 已经会把自己算进去，因此也要确认 B、C 和 D 的列表中都有 A。
- 如果计入各自的本地节点 ID 后，集合仍然不同，请用约定的完整列表替换有差异的列表，并用修正后的配置重启受影响的对等节点。

领导者选举和法定人数规则见 [HotStuff 设计](docs/hotstuff-design.md#algorithm-chained-event-driven-hotstuff)。

## 从点击按钮到更新共享计数器

1. 在接收点击前，让每个副本订阅已提交的命令。使用 [`ConsensusNode` 门面](docs/hotstuff-design.md#facade-srcmoders)时，通过 `node.subscribe_committed(&runtime)` 按执行顺序接收 `CommittedCommand`。
2. 用户点击 **+1** 时，将操作编码为 `increment` 的 UTF-8 字节，并传给当前领导者上的 `node.propose(...)`。调用成功表示提案已被接收。等到提交后再更新共享计数器。
3. 收到已提交的命令后，解码命令，将本地副本的计数器加一，并显示新值。在 Raft 中，`ClientPropose` 将字节传给状态机，提交后 `ApplyCommitted` 将条目传给驱动循环。

如果要显示等待状态，可以在编码后的 `increment` 命令中加入应用生成的操作 ID，用它将已提交的命令与点击对应起来。点击后立即显示 **等待提交…**，继续显示上次提交后的计数，并阻止重复点击触发同一操作。如果界面等待超时，显示 **尚未确认** 并继续监听。即使超时，只要收到对应的提交，就应用命令并显示更新后的计数和 **已保存**。只有确认原操作已不可能提交，或应用按操作 ID 去重且重试沿用同一 ID 时，才重试。

- [原生应用中的 Raft](docs/architecture.md#native-adapter)。通过 `spawn_native` 启动，使用返回的 `RaftNode` 的 `propose` 和 `subscribe_committed()`。从 `LogEntry.command` 读取字节。
- [浏览器中的 Raft](docs/architecture.md#webassembly-adapter)。使用 `WasmRaftNode`，注册 `onCommitted` 以接收已提交的命令字节，并将 `Uint8Array` 传给领导者上的 `propose`。

## 共识模式

| 模式 | 故障模型 | 引擎 | 可用条件 |
| --- | --- | --- | --- |
| `ConsensusMode::Trusted` | 崩溃故障 (CFT)，容忍 `f = floor((n-1)/2)` | Raft | 标准构建 |
| `ConsensusMode::Untrusted` | 拜占庭故障 (BFT)，容忍 `f = floor((n-1)/3)` | 仅用于对比评估的 chained HotStuff | `hotstuff` feature |

表格和快速入门中的术语见[共识术语表](#共识术语表)。

`floor` 表示向下取整。这里的 `n` 是集群中 Raft 节点或 HotStuff 验证者的总数，包括本地节点或验证者。
例如，三个 Raft 节点可容忍一个崩溃故障。三个 HotStuff 验证者可容忍零个拜占庭故障，
四个则可容忍一个。

对 HotStuff 而言，这个数量保证的是安全性，即正确的验证者不会提交互相矛盾的内容，并不保证持续推进。
此引擎要求领导者轮换中有四个连续的验证者在线才能提交，因此四验证者集群在有一个停机期间会停止提交。
参见[测量结果](docs/benchmarks.ja.md)（日文）。

`ConsensusNode` 门面把引擎的选择隐藏在统一的 `propose` / `subscribe_committed` API 之后，因此
模式在创建节点时选定，不会出现在你的应用代码里。

> [!IMPORTANT]
> 两种线路协议互不兼容。集群中所有节点必须以相同模式构建。

## 共识术语表

- **Quorum（法定人数）** 是达成共识所需的最少不同参与者数量。Raft 要求过半数，HotStuff 要求 `n - f` 个验证者。
- **Term（任期）** 是 Raft 中从选举开始的一段编号时期。每个任期最多选出一位领导者。
- **Leader（领导者）** 是在 Raft 中提议新日志条目或在 HotStuff 中提议新区块的节点。
- **View（视图）** 是 HotStuff 中有指定领导者的编号轮次。
- **QC（Quorum Certificate，法定人数证书）** 汇集了法定人数的验证者对同一区块和视图的签名投票，在代码中称为 `QuorumCert`。
- **3-chain（三链）** 由三个直接相连的区块组成，它们在连续视图中各自获得 QC。三链形成后，可以提交最早的区块及其尚未提交的祖先区块。
- **`f`** 是该模式最多可容忍的故障参与者数量。

## 安装

未发布到 crates.io —— `mistlib-core` 以 git 依赖形式分发，而 crates.io 不接受 git 依赖。请直接
依赖本仓库：

```toml
[dependencies]
mistlib-consensus-core = { git = "https://github.com/tik-choco-lab/mistlib-consensus.git", rev = "<commit>" }
```

目前尚未打过发布标签，如需可重现的构建请固定 `rev`。引擎本身会作为
[mistlib](https://github.com/tik-choco-lab/mistlib) 的标签固定依赖一并引入，无需另行准备。

这样只会引入 Raft。如需评估 HotStuff，请启用对应的 feature：

```toml
mistlib-consensus-core = { git = "https://github.com/tik-choco-lab/mistlib-consensus.git", rev = "<commit>", features = ["hotstuff"] }
```

## 用法

```rust
use mistlib_consensus_core::{ConsensusNode, NodeId, RaftConfig, RaftNode, MemoryStorage};

// 可信网格 —— Raft。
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

启用 `hotstuff` feature 后，同一门面也可以包装 HotStuff 节点：

```rust
use mistlib_consensus_core::hotstuff::{
    Ed25519Crypto, HotStuffNode, MemoryBlockStore, PacemakerConfig,
};

// 仅用于对比评估的 chained HotStuff (Ed25519)
// 签名密钥与验证者公钥注册表由调用方提供；
// 密钥分发不在本库范围内。
let hs = HotStuffNode::new(
    id, validators, PacemakerConfig::default(),
    runtime.clone(), transport,
    MemoryBlockStore::new(),
    Ed25519Crypto::new(signing_key, registry),
);
hs.start();
let node = ConsensusNode::untrusted(hs);
```

无论哪一种，之后的部分完全相同：

```rust
// 只有当前的领导者才会成功。
let seq = node.propose(b"command".to_vec()).await?;

// 在每个节点上按顺序应用已提交的命令。
let mut committed = node.subscribe_committed(&runtime);
while let Some(cmd) = committed.recv().await {
    apply(cmd.sequence, &cmd.command);
}
```

## API

| 调用 | 作用 |
| --- | --- |
| `propose(bytes)` | 提交一条命令。只有领导者会接受，返回其序号 |
| `subscribe_committed(&runtime)` | `CommittedCommand { sequence, view, command }` 的有序流 |
| `is_leader()` / `leader_hint()` | 本节点是否为领导者，以及它认为谁是领导者 |
| `add_peer(id)` / `remove_peer(id)` | 变更成员集合（运维者可信 —— 见状态一节） |
| `shutdown()` | 停止驱动任务 |

`sequence` 始终递增。HotStuff 从 1 开始连续编号，没有空洞。在 Raft 中它是日志索引：领导者更替后或成员变更时，Raft 会自行追加条目，编号因此会跳过。不要把跳过的编号当作命令丢失。

启用 `hotstuff` feature 后，可在对比测试中使用 `NoopCrypto`。它在保留 HotStuff
确定性领导者轮换的同时关闭签名校验，但会让引擎失去拜占庭容错能力 —— 不要用它来掩盖密钥分发上的问题。

## 配置

Raft 计时 —— `RaftConfig`：

| 键 | 默认值 | 含义 |
| --- | --- | --- |
| `election_timeout_min_ms` | `150` | 随机化选举超时的下界 |
| `election_timeout_max_ms` | `300` | 同一超时的上界 |
| `heartbeat_interval_ms` | `50` | 领导者心跳间隔；应远小于选举超时下界 |

HotStuff 起搏器 —— `PacemakerConfig`（`hotstuff` feature）：

| 键 | 默认值 | 含义 |
| --- | --- | --- |
| `base_timeout_ms` | `400` | 视图超时；在 QC 推进视图之前，每次连续超时翻倍 |
| `max_timeout_ms` | `8000` | 该退避的上限 |

两者都是延迟预算。短于网格往返时间的超时会引发无谓的领导者更替；跨广域网的网格应调大。

## 在 mistlib 上运行

在原生环境中，`MistTransport` 包装 mistlib 的 `L1Transport`，并把接收端交给你接入自己的分发器：

```rust
let (transport, inbound_rx) = MistTransport::new(l1_transport);
let node = RaftNode::new(id, peers, config, runtime, Arc::new(transport), storage);
node.attach_inbound(inbound_rx);
node.start();
```

请从你的 `L1Notifier` 调用 `transport.handle_incoming(&from, &bytes)`。`HotStuffMistTransport`
的形态完全相同。

在浏览器中，网络实现通常位于 JS 一侧，因此 wasm 构建改为接收一个发送回调：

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

## 从源码构建

```sh
cargo test --workspace                      # 标准构建（仅 Raft）
cargo test --workspace --features bft       # 含 BFT 引擎
cargo test --workspace --features hotstuff  # 包含 HotStuff 引擎

rustup target add wasm32-unknown-unknown
cd mistlib-consensus-wasm && wasm-pack build --target web --release
```

## 架构

Raft 和可选的 HotStuff 引擎都是 sans-IO 的：一个不接触时钟、网络与 async 的纯状态机，外面包一层持有定时器和事件
循环的驱动。

- [`docs/architecture.md`](docs/architecture.md) —— crate 布局、四个层次、适配器，以及相对
  Raft 论文的已知偏离
- [`docs/hotstuff-feature.md`](docs/hotstuff-feature.md) —— `hotstuff` feature 的范围、迁移说明，
  以及对相关仓库的影响（英文）
- [`docs/bft-selection.ja.md`](docs/bft-selection.ja.md)、
  [`docs/bft-engine-design.ja.md`](docs/bft-engine-design.ja.md) —— BFT 协议的比较与选型，
  以及 `bft` 引擎的设计、已验证的范围和未实现的部分（日文）
- [`docs/benchmarks.ja.md`](docs/benchmarks.ja.md) —— Raft、HotStuff 与 `bft` 引擎在 4 至 1000 个节点上的测量对比，
  包括故障场景与复现步骤。超过 64 个节点时，Raft 与 `bft` 以加入学习者的方式测量，
  所有节点都投票的情形则用评估用原型测量。300 与 1000 个节点的 Raft 仅能在评估用构建中运行，标准上限为 64 个学习者（日文）
- [`docs/hotstuff-design.md`](docs/hotstuff-design.md) —— HotStuff 投票规则、3-chain 提交、
  安全性论证与 v1 限制

## 状态

实验性质。可用于原型与研究，但未针对生产环境做加固，也未经过外部安全审计。具体而言：

- **Raft 对每个跟随者一次只发送一条追加消息。** 等待应答期间到达的命令会合并到下一条追加消息中（最多 128 条）。
  消息不会再不断堆积，但命令最多可能多等一次往返。在四个节点、单程延迟 25–35 ms、每秒 20 条命令的条件下，
  每条命令需要 11 条消息，提交延迟的 p99 为 182 ms。节点达到 80 个以上时，高负载可能超出 100 Mbps 的上行带宽，
  从而引发选举，并可能使提交停止。
- **HotStuff 在容忍范围内的故障下也可能停止提交。** 领导者轮换中需要有四个连续的验证者在线。
  四验证者集群只要有一个停机就会停止提交。已提交的内容仍保持一致。
- **`bft` 引擎会为每个停机的提案者等待。** 在默认超时和 25–35 ms 单程延迟下，每遇到一个停机的提案者，
  提交会中断约 3.2 秒。若停机的提案者在轮换中相邻，等待时间会累加：16 个验证者中有 5 个停机时约为 30 秒。
- **Raft 和 HotStuff 的内置存储仅在内存中。** `MemoryStorage` / `MemoryBlockStore` 无法在重启后存活。对 HotStuff
  而言这不只是不便，而是**直接关乎安全性**：忘记 `last_voted_view` 或 `locked_qc` 的副本可能在
  重启后被诱导做出相互矛盾的投票。生产环境需要 `RaftStorage` / `BlockStore` 的磁盘持久化实现。
- **成员变更依赖运维者可信。** `add_peer` / `remove_peer` 直接生效，不经过日志复制，HotStuff 也没有
  重配置。`bft` 引擎则通过日志对变更达成一致。
- **`bft` 引擎不会删除已提交的区块，** 启动时会全部读取。检查点已有设计，但尚未实现。
- **HotStuff 已存储的历史仍需保留策略。** 缺失区块通过有界请求和经过验证的祖先批次获取，
  待处理提案受数量、字节数和视图窗口限制。存储仍保留已接受或已认证的历史；检查点和安全的历史
  清理仍是后续工作，较大的同步缺口可能需要重复下载祖先批次。
- **法定人数证书的规模为 O(n)。** 它是一个 Ed25519 签名向量；门限签名 / BLS 聚合仍是后续工作。
- **入站流控不完整。** 线路消息有大小上限，但入站通道无界。按验证者限流仅覆盖区块请求
  的响应；通用的按对等节点入站限流和应用命令准入仍需由集成方负责。

API 尚不稳定，线路格式也可能在版本之间变化。

## 许可

[Mozilla Public License 2.0](LICENSE) —— 与其所构建于之上的
[mistlib](https://github.com/tik-choco-lab/mistlib) 采用相同许可。
