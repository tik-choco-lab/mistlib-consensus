<div align="center">

# mistlib-consensus

**P2P メッシュのための複製ステートマシン — Raft ベース。**

[![status](https://img.shields.io/badge/status-experimental-orange)](#ステータス)
[![engine](https://img.shields.io/badge/mistlib-v0.7.1-2f6feb)](https://github.com/tik-choco-lab/mistlib)
[![license](https://img.shields.io/badge/license-MPL--2.0-blue)](LICENSE)

[English](README.md) · 日本語 · [简体中文](README.zh.md)

</div>

---

P2P メッシュでは各ノードが世界の複製を持ち、複製はやがてずれます。このライブラリはその下に順序
付きログを敷きます。どのノードからコマンドを提案しても、全ノードが同じコマンドを同じ順序で適用
します。

[mistlib](https://github.com/tik-choco-lab/mistlib) のランタイムとトランスポート抽象の上に構築
しています。Rust 製で、コアはネイティブに加えて `wasm32-unknown-unknown` 向けにもビルドできる
ため、同じ合意処理がブラウザのタブでもサーバでも動きます。

| ピアに想定される障害 | 最初に試す例 |
| --- | --- |
| クラッシュすることはあっても、それ以外はプロトコルに従う | [Raft のクイックスタート](#raft-quickstart) |
| 矛盾する投票を送るなど、プロトコルに違反することがある | 標準ビルドは対応していません。実験的で未監査の [`bft` エンジン](#bft-quickstart)を検討してください。 |

## 順序付きログが必要になるのはいつか

ピア A が共有リストの名前を **今日** に、ピア B が同じリストの名前を **今週** に変更するとします。

- ピア A が **今日**、**今週** の順に変更を適用すると、最終的な名前は **今週** になります。
- ピア B が **今週**、**今日** の順に変更を適用すると、最終的な名前は **今日** になります。

両方のピアが **今日**、**今週** の順で適用することに合意すれば、どちらでも最終的な名前は **今週** になります。共有操作の順序によって機能の結果が変わる場合、順序付きログを使えば、各ピアが同じ順序で操作を適用できます。[Raft のクイックスタート](#raft-quickstart)で、各ピアがコミット済みのコマンドを適用する様子をローカルで確認できます。

### 1 つのコミット済みコマンドで共有項目を移動する

アプリで定義した `MoveItem` コマンドを 1 つだけ `ClientPropose` で送信します。

```text
Before: Inbox = ["card-7"], Today = []
MoveItem { itemId: "card-7", from: "Inbox", to: "Today" }
After:  Inbox = [], Today = ["card-7"]
```

`ApplyCommitted` を処理するときは、1 回の状態更新で項目を移動元から削除し、移動先の末尾に追加します。更新がすべて完了してから両方のリストを描画します。項目は途中で消えることなく移動し、**Today** に 1 件だけ表示されます。

### 古い表示から送信した名前変更の競合を解消する

`ApplyCommitted` を処理するとき、アプリの決定論的な適用ロジックで、コマンドが想定するリビジョンとリストの現在のリビジョンを比較します。各ピアは、コミット済みのコマンドとリストの現在の状態から同じ判断を下します。一致すれば名前を変更し、リビジョンを 1 つ進めます。一致しなければ競合を返し、名前とリビジョンを維持します。

1. A と B はどちらもリビジョン 1 の **受信箱** を表示しています。A は **今日**、B は **今週** への名前変更を、どちらもリビジョン 1 を前提として送信します。
2. A の名前変更が先に適用されます。リビジョン 1 が一致するため、名前は **今日** になり、リビジョンは 2 になります。
3. B のコミット済みの名前変更を適用すると、想定はリビジョン 1 ですが、現在はリビジョン 2 です。リストはリビジョン 2 の **今日** のままです。B には **「リストの名前が『今日』に変更されました」** と表示し、入力欄には **今週** を残します。
4. B が再送信を確定したら、リビジョン 2 を前提に **今週** への新しい名前変更を送信します。適用時にリビジョン 2 が一致するため、名前は **今週** になり、リビジョンは 3 になります。

### 共有編集のタイムスタンプをそろえる

A が **Inbox** を **Today** に変更する提案を送るとき、A の時計を一度だけ読み取り、名前や想定するリビジョンと一緒にタイムスタンプをコマンドに含めます。たとえば、`{ title: "Today", expectedRevision: 1, editedAtMs: 1700000000000 }` を `ClientPropose` で送ります。各ピアが `ApplyCommitted` を処理し、リビジョンが一致したら、名前を変更し、リビジョンを 1 つ進め、自分の時計を読まずにコマンドの `editedAtMs` を保存します。両方のタブに **Today**、リビジョン 2、同じタイムスタンプが保存されるので、編集時刻で並べ替えるときも同じ値が使われます。

### 共有リストへの追加を再試行する

1. ユーザーが **牛乳** を追加するとき、コマンドに一意の操作 ID を含めます。確認前に接続が切れたら、入力欄に **牛乳** を残し、**未確認** と **再試行** ボタンを表示します。再試行では同じ操作 ID と入力内容を送信します。
2. `ApplyCommitted` の処理では、操作 ID が初めて現れたときだけ項目を追加します。項目を適用済みの場合でも、同じ ID のコミットで保留中の追加を確認できます。復元後の再試行も識別できるよう、スナップショットにはリストと適用済みの操作 ID を一緒に保存します。
3. ユーザーが意図して **牛乳** をもう一度追加する場合は、新しい操作 ID を割り当て、両方の項目を表示します。

依存関係がキャッシュされていれば、次の例をローカルで実行できます。同じ ID のコミット済み追加コマンドを 2 回適用して項目が 1 件であることを確認し、同じ内容を新しい ID で適用して 2 件になることを確認します。ピアや外部サービスを起動する必要はありません。

```sh
cargo run --offline --locked -p mistlib-consensus-core --example shared_list_retry
```

### 初回表示で読み込み中と空のリストを区別する

アプリが管理する `listStatus` の初期値を `loading` にします。アプリがリストの初期状態を読み込んで反映できたら、空であることが確認できた場合も含めて `ready` にします。読み込みに失敗したら `failed` にします。**再試行** を選ぶと `loading` に戻り、読み込みをやり直します。`ApplyCommitted` は適用すべきコミット済みの編集を渡します。コミットの通知がない間も、初回の読み込みが完了したかどうかは判断できません。

| ローカルの確認用データ（`listStatus`、項目） | ユーザーに表示する内容 |
| --- | --- |
| `loading`、`[]` | **リストを読み込み中…** |
| `ready`、`[]` | **最初の項目を追加** ボタン |
| `ready`、`["牛乳"]` | **牛乳** が入ったリスト |
| `failed`、`[]` | **リストを読み込めませんでした** と **再試行** ボタン |

## 合意モードの選び方

- アプリの開発には **Raft**（`ConsensusMode::Trusted`）を使います。標準ビルドに含まれる唯一のエンジンです。ピアがプロトコルに従うことを前提とし、一部のクラッシュやオフラインには耐えられます。
- 信頼できないピアがいる場合は、別の [`bft` エンジン](#bft-quickstart)を検討してください。実験的で未監査のため、既定では無効です。
- **HotStuff は比較評価専用です。** `ConsensusMode::Untrusted` が選ぶのは HotStuff です。利用には [`hotstuff` feature](docs/hotstuff-feature.md) が必要です。

> [!WARNING]
> 実験的な実装であり、セキュリティ監査を受けていません。依存する前に
> [ステータス](#ステータス)を読んでください。

<a name="raft-quickstart"></a>

## クイックスタート：Raft で最初のコマンドをコミット

リポジトリのルートから `cargo run --offline --locked -p mistlib-consensus-core --example raft_first_commit` を実行すると、メモリ内の 3 ノードが同じコマンドを適用する様子を確認できます。[サンプルコード](mistlib-consensus-core/examples/raft_first_commit.rs)も参照してください。

`--offline` を使うには、デモに必要な依存関係が Cargo のローカルキャッシュにそろっている必要があります。チェックアウト直後は、依存関係が見つからず、デモが始まる前に Cargo がエラーで終了することがあります。その場合は、インターネットに接続した状態で `--offline` だけを外し、`--locked` は残して同じコマンドを再実行してください。Cargo が不足している依存関係をダウンロードしてデモを実行します。

各ノードについて 1 行ずつ出力されます。

```text
node 1 applied #1 hello
node 2 applied #1 hello
node 3 applied #1 hello
```

**端末間で最初の共有編集が反映されない場合：** 3 行の `node … applied` は、メモリ内の Raft ノードがコマンドをコミットして適用したことを示します。このデモでは、単一プロセス内でメッセージ配信をシミュレートします。

- **ピアに接続できない場合：** アプリのトランスポートで、両端末が互いにメッセージを送受信できるか確認します。
- **ピアに接続できるが、編集がコミット待ちの場合：** Raft のリーダーが選出され、設定されている投票メンバーの過半数から、編集の複製に対する応答がリーダーに届いているか確認します。投票メンバーが 2 台なら両方が必要です。ローカルの `ApplyCommitted` 出力に編集 ID が含まれるか確認します。

アプリに Raft を組み込むには、次の API から始められます。

- **ブラウザー:** JavaScript 向けの [`WasmRaftNode`](mistlib-consensus-wasm/src/node.rs) を使います。`setSendCallback` でアプリのトランスポートからメッセージを送信し、受信したメッセージは `handleIncoming` で Raft に渡します。
- **ネイティブ:** Tokio ランタイム内で、トランスポートとストレージを渡して [`spawn_native`](mistlib-consensus-native/src/spawn.rs) を呼び出します。Raft ノードはすぐに起動します。

ユーザーが共有編集を送信したら **コミット待ち** と表示し、`ClientPropose` で送るコマンドのバイト列に編集ごとに一意の ID を含めます。`Proposed` はリーダーがコマンドをログに追加したことを示します。ローカルノードが同じ編集 ID のエントリを `ApplyCommitted` で出力するまで、コミット待ちの表示を続けます。そのエントリをローカルに適用してから **コミット済み** と表示します。上の各 `node … applied` 行は、その行に示されたノードでのこの状態遷移に対応します。確認に予想より時間がかかる場合は、コミット待ちの状態を維持し、**まだ確認を待っています** と表示します。

過半数が必要なことを確認するには、`cargo run --offline --locked -p mistlib-consensus-core --example raft_first_commit -- --quorum` を実行します。この[サンプル](mistlib-consensus-core/examples/raft_first_commit.rs)では、3 ノードのうち選出済みのリーダーだけが稼働している間、コマンドは適用されません。2 台目のノードが再接続すると、両方のノードが同じコマンドを 1 回ずつ適用します。

Rust をインストールし、Cargo の依存関係がキャッシュされた状態で、リポジトリのルートから実行します。

```sh
cargo test --offline --locked -p mistlib-consensus-core --lib state::tests::log_replication_and_commit_advance_on_quorum -- --exact
```

成功すると `1 passed; 0 failed` と表示されます。この決定的なテストでは、複製の応答を模擬し、Raft がクォーラムでの複製を確認するとコミットインデックスを進め、提案されたコマンドを適用することを確認します。

オフラインモードで Cargo が `can't checkout` や `no matching package named` と表示した場合、ローカルキャッシュに依存関係が不足しており、テストはまだ始まっていません。`Cargo.lock` に記録された依存関係がすでにキャッシュされている環境で、リポジトリのルートから同じコマンドを再実行してください。

ブラウザーアプリでは、[再読み込み後の Raft の状態を確認する](#browser-reload)を参照してください。

### 再参加したピアが Raft の変更に追いつくことを確認する

同じ依存関係がキャッシュされた状態で、リポジトリのルートから実行します。

```sh
cargo test --offline --locked -p mistlib-consensus-core --lib state::tests::returning_follower_applies_missed_commands_in_order -- --exact
```

成功すると `1 passed; 0 failed` と表示されます。テストでは 3 台のうち 1 台へのメッセージ配信を止め、その間にリーダーともう 1 台のフォロワーが 2 つのコマンドをコミットします。配信を再開すると、再参加したフォロワーは受け取れなかった両方のコマンドをログ順に `ApplyCommitted` で出力します。再接続したローカルノードが未反映のエントリを `ApplyCommitted` で出力し、アプリがそれらをローカルの状態に適用するまで、**同期中** と表示します。この例では、2 つ目のコマンドを適用した時点で **同期中** の表示を解除します。アプリが 60 秒以内に再接続できる割合は別途測定します。

<a name="browser-reload"></a>

### 再読み込み後の Raft の状態を確認する

`WasmRaftNode` はインスタンスごとに新しい `MemoryStorage` を作成し、ストレージを指定するオプションはありません。再読み込み後は、同じノード ID を使ってもローカルのログとスナップショットが失われ、任期と投票が初期化されます。タブの以前のメモリからコミット済みの名前変更を再適用することはできません。

リストの管理と復元はアプリが担当します。たとえば、コミット済みの変更を適用したリストを IndexedDB に保存して同じブラウザーで復元するか、共有状態を永続化するサービスから読み込みます。リストを復元するまでは **読み込み中** または **同期中** と表示し、復元の結果が空の場合にだけ空のリストを表示します。

同じ依存関係がキャッシュされている状態で、リポジトリのルートから次のオフラインテストを実行します。期待される結果は `1 passed; 0 failed` です。テストではリストの名前変更をコミットして適用した後、アプリの状態を作り直し、ブラウザーラッパーと同様に新しいストレージで Raft コアを初期化します。作り直した状態には名前変更が反映されていません。

```sh
cargo test --offline --locked -p mistlib-consensus-core --lib state::tests::recreating_raft_with_fresh_memory_storage_loses_committed_command -- --exact
```

<a name="bft-quickstart"></a>

## 任意：BFT エンジンを試す

`bft` feature は、うそをつく参加者がいるメッシュのためのエンジンを加えます。署名付きの投票を 2 回行って確定し、投票の記録を永続化します。命令はどのノードからでも出せます。既定では無効で、実験的な段階です。外部の監査は受けておらず、[選定文書](docs/bft-selection.ja.md)にある特許の確認事項も残っています。HotStuff は比較用に残しています。

```sh
cargo run --offline --locked -p mistlib-consensus-core --features bft --example bft_first_commit
```

[この例](mistlib-consensus-core/examples/bft_first_commit.rs)では、4 台のうち 3 台のバリデータを動かし、3 台すべてが同じ命令を適用します。

- **バリデータ:** 4 台以上が必要です。`n` 台で `floor((n - 1) / 3)` 台までの故障に耐えます。それを超えて離脱すると、戻るまで確定が止まります。
- **Native:** `FileStore` を開き、`open_identity` でバリデータ ID を得てから、[`mistlib-consensus-native`](mistlib-consensus-native/src/bft.rs) の `spawn_native_bft` を呼びます。`BftMistTransport` は mistlib の `L1Transport` で送信します。受信したバイト列は `BftNode::handle_incoming` に渡します。
- **ブラウザ:** [`WasmBftStore` と `WasmBftNode`](mistlib-consensus-wasm/src/bft_node.rs) を使います。保存先は IndexedDB で、同時に開けるタブは 1 つです。
- **保存領域:** 署名鍵と投票の記録が入っています。複製やバックアップからの復元はしないでください。失った端末は、新しい鍵で参加し直します。
- **命令:** `submit` は待ち行列に入れるだけです。確定は `committed_from(sequence)` で受け取ります。抜けはありません。再起動の前に確定を確認できなかった `Command` は、同じものを出し直せます。ログに入るのは多くて 1 回です。

### 未検証の範囲

`bft` エンジンは、試験、範囲を限ったモデル検査、障害のシミュレーションに合格しています（[検証記録](docs/bft-verification.ja.md)）。次の項目は確かめていません。

- **実際の通信環境:** 別々の端末、WebRTC、休止するブラウザのタブ。計測はシミュレーションか 1 台の計算機の中だけで行ったため、timeout の既定値は仮の値です。
- **安全性の証明:** モデル検査は、4 台、1 つの高さで、限られた深さまでしか調べていません。ほかの台数での証明はなく、参加者の変更はシミュレーションと単体試験だけです。
- **電源断:** 再起動は試験しましたが、本物の電源断や、書き込みの完了を偽る保存先は試していません。
- **外部の確認:** セキュリティ監査も、特許についての専門家の見解も得ていません。

全項目は[設計文書](docs/bft-engine-design.ja.md#104-検査できていないこと)にあります。本番環境では使わないでください。

<a name="hotstuff-quickstart"></a>

## 比較評価用に HotStuff を試す

HotStuff は標準ビルドに含まれません。この節のコマンドとコードには `hotstuff` feature が必要です。

シミュレーションでは、[4 台のうち 1 台が停止すると確定が止まりました](docs/benchmarks.ja.md#42-許容数の停止が続くとき)。[全台を同時に再起動した場合](docs/benchmarks.ja.md#44-切断分断再起動からの復旧)も、28 秒の計測が終わるまで確定が再開しないことがありました。

リポジトリのルートから次のコマンドを実行すると、メモリ内の 4 台のバリデータが同じコマンドを適用する様子を確認できます。

```sh
cargo run --offline --locked -p mistlib-consensus-core --features hotstuff --example hotstuff_first_commit
```

この例ではローカルシミュレーションに `NoopCrypto` を使用します。ビザンチン障害 1 件への耐性を試すには、ローカルノードを含めて**異なるバリデータが少なくとも 4 つ**必要です。

### HotStuff のバリデータ設定を確認する

最初の共有操作がコミット待ちのままなら、トランスポートを調べる前に、すべてのピアでバリデータ ID を比較します。比較する集合には、各ピア自身のノード ID も含めます。HotStuff は自ノードの ID を自動で追加し、重複を除いてから ID をソートし、リーダーの選出に使います。

- 4 バリデータ構成では、すべてのピアに同じ完全な一覧（例として `A, B, C, D`）を設定します。各ピアは自分自身の ID をローカルノード ID として使います。異なる 4 つのバリデータでビザンチン障害を 1 件まで許容でき、定足数には 3 票が必要です。
- A の設定一覧に A がなければ、完全な一覧を比較しやすいように A を明示的に追加します。A はすでに自分自身を数えるので、B、C、D の一覧にも A があることを確認します。
- 各ピア自身の ID を含めても集合が異なる場合は、異なる一覧を合意した完全な一覧に置き換え、設定を修正したピアを再起動します。

リーダーの選出と定足数の規則は [HotStuff の設計](docs/hotstuff-design.md#algorithm-chained-event-driven-hotstuff)を参照してください。

## ボタンのクリックから共有カウンターの更新まで

1. クリックを受け付ける前に、各レプリカでコミット済みコマンドを購読します。[`ConsensusNode` ファサード](docs/hotstuff-design.md#facade-srcmoders)では、`node.subscribe_committed(&runtime)` で `CommittedCommand` を適用順に受け取ります。
2. ユーザーが **+1** をクリックしたら、操作を `increment` の UTF-8 バイト列に変換し、現在のリーダーの `node.propose(...)` に渡します。呼び出しの成功は提案が受理されたことを示します。共有カウンターの更新はコミットまで待ちます。
3. コミット済みコマンドを受け取ったら、デコードしてローカルレプリカのカウンターに 1 を加え、新しい値を表示します。Raft では `ClientPropose` がバイト列を状態機械に渡し、コミット後に `ApplyCommitted` がエントリをドライバーに渡します。

コミット待ちを表示する例では、アプリで生成した操作 ID を `increment` コマンドに含め、コミット済みのバイト列をクリックに対応付けます。クリック直後に **コミット待ち…** と表示し、最後にコミットされたカウントを表示したまま、同じ操作の連打を防ぎます。UI がタイムアウトしたら **コミット未確認** と表示し、購読を続けます。タイムアウト後でも、対応するコミットが届いたら適用し、更新されたカウントと **保存済み** を表示します。再試行は、元の操作が今後コミットされないと確認できた場合、またはアプリが操作 ID で重複適用を防ぎ、同じ ID を再利用する場合に限ります。

- [ネイティブの Raft](docs/architecture.md#native-adapter)。`spawn_native` で起動し、返された `RaftNode` の `propose` と `subscribe_committed()` を使います。バイト列は `LogEntry.command` から取得します。
- [ブラウザーの Raft](docs/architecture.md#webassembly-adapter)。`WasmRaftNode` を使い、`onCommitted` を登録してコミット済みのバイト列を受け取り、リーダーの `propose` に `Uint8Array` を渡します。

## 合意モード

| モード | 障害モデル | エンジン | 利用条件 |
| --- | --- | --- | --- |
| `ConsensusMode::Trusted` | クラッシュ障害 (CFT)、`f = floor((n-1)/2)` まで許容 | Raft | 標準ビルド |
| `ConsensusMode::Untrusted` | ビザンチン障害 (BFT)、`f = floor((n-1)/3)` まで許容 | 比較評価専用の chained HotStuff | `hotstuff` feature |

表やクイックスタートに出てくる用語は[合意用語集](#合意用語集)を参照してください。

`floor` は小数点以下を切り捨てます。ここで `n` は、自ノード（または自バリデータ）を含む、
クラスタ内の Raft ノードまたは HotStuff バリデータの総数です。たとえば、Raft の 3 ノード構成はクラッシュ障害を 1 件まで
許容します。HotStuff では、3 バリデータ構成で許容できるビザンチン障害は 0 件、4 バリデータ構成では 1 件です。

HotStuff でこの数が保証するのは安全性、つまり正しいバリデータの確定内容が食い違わないことです。確定が進み続けることは
保証しません。このエンジンは、リーダーの輪番で動作中のバリデータが 4 つ続かないと確定できず、4 バリデータ構成では
1 つ止まっている間、確定も止まります。[計測結果](docs/benchmarks.ja.md)を参照してください。

`ConsensusNode` ファサードが単一の `propose` / `subscribe_committed` API の裏にエンジンの選択を
隠すため、モードは構築時の判断であって、アプリケーションのコードには現れません。

> [!IMPORTANT]
> 2つのワイヤプロトコルには互換性がありません。クラスタ内の全ノードを同じモードでビルドする
> 必要があります。

## 合意用語集

- **Quorum（定足数）** は、合意に必要な異なる参加者の最小数です。Raft では過半数、HotStuff では `n - f` 人のバリデータです。
- **Term（任期）** は、選挙から始まる Raft の番号付きの期間です。1 つの任期で選出されるリーダーは最大 1 人です。
- **Leader（リーダー）** は、Raft で新しいログ項目を、HotStuff で新しいブロックを提案するノードです。
- **View（ビュー）** は、リーダーが指定された HotStuff の番号付きラウンドです。
- **QC（Quorum Certificate、定足数証明書）** は、同じブロックとビューに対する定足数分の署名付き投票をまとめたものです。コード上の名前は `QuorumCert` です。
- **3-chain** は、連続するビューで QC によって証明された、直接つながる 3 つのブロックです。成立すると、最も古いブロックとその未コミットの祖先をコミットできます。
- **`f`** は、そのモードで許容できる障害のある参加者の最大数です。

## 導入

crates.io では配布していません。`mistlib-core` が git 依存として配布されており、crates.io は
git 依存を受け付けないためです。このリポジトリを直接参照してください。

```toml
[dependencies]
mistlib-consensus-core = { git = "https://github.com/tik-choco-lab/mistlib-consensus.git", rev = "<commit>" }
```

まだリリースタグを切っていないので、再現可能なビルドが必要なら `rev` を固定してください。
エンジン本体は [mistlib](https://github.com/tik-choco-lab/mistlib) のタグ固定依存として一緒に
入ります。ほかに用意するものはありません。

この指定で入るのは Raft だけです。HotStuff を評価する場合は feature を有効にします。

```toml
mistlib-consensus-core = { git = "https://github.com/tik-choco-lab/mistlib-consensus.git", rev = "<commit>", features = ["hotstuff"] }
```

## 使い方

```rust
use mistlib_consensus_core::{ConsensusNode, NodeId, RaftConfig, RaftNode, MemoryStorage};

// 信頼できるメッシュ — Raft。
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

`hotstuff` feature を有効にすると、同じファサードで HotStuff ノードも扱えます。

```rust
use mistlib_consensus_core::hotstuff::{
    Ed25519Crypto, HotStuffNode, MemoryBlockStore, PacemakerConfig,
};

// 比較評価専用の chained HotStuff (Ed25519)
// 署名鍵と validator 公開鍵レジストリは呼び出し側が用意します。
// 鍵の配布はこのライブラリの範囲外です。
let hs = HotStuffNode::new(
    id, validators, PacemakerConfig::default(),
    runtime.clone(), transport,
    MemoryBlockStore::new(),
    Ed25519Crypto::new(signing_key, registry),
);
hs.start();
let node = ConsensusNode::untrusted(hs);
```

どちらでも、その先は同じです。

```rust
// 成功するのは現在のリーダーだけ。
let seq = node.propose(b"command".to_vec()).await?;

// コミットされたコマンドを全ノードで同じ順序に適用する。
let mut committed = node.subscribe_committed(&runtime);
while let Some(cmd) = committed.recv().await {
    apply(cmd.sequence, &cmd.command);
}
```

## API

| 呼び出し | 動作 |
| --- | --- |
| `propose(bytes)` | コマンドを投入する。受け付けるのはリーダーのみで、シーケンス番号を返す |
| `subscribe_committed(&runtime)` | `CommittedCommand { sequence, view, command }` の順序付きストリーム |
| `is_leader()` / `leader_hint()` | 自ノードがリーダーか、誰がリーダーだと考えているか |
| `add_peer(id)` / `remove_peer(id)` | メンバー集合を変更する（運用者信頼 — ステータス参照） |
| `shutdown()` | ドライバタスクを停止する |

`sequence` は必ず増えていきます。HotStuff では 1 から始まる欠番のない連番です。Raft ではログの番号なので、リーダー交代の後やメンバー変更で Raft 自身が項目を追加すると、番号が飛びます。飛んだ番号を命令の欠落と扱わないでください。

`hotstuff` feature では、比較試験で `NoopCrypto` も使えます。HotStuff の
決定的なリーダーローテーションを保ったまま署名検証を無効化します。エンジンをビザンチン耐性のないものにするので、鍵配布の
問題を黙らせる目的で使わないでください。

## 設定

Raft のタイミング — `RaftConfig`:

| キー | 既定値 | 意味 |
| --- | --- | --- |
| `election_timeout_min_ms` | `150` | ランダム化された選挙タイムアウトの下限 |
| `election_timeout_max_ms` | `300` | 同じくその上限 |
| `heartbeat_interval_ms` | `50` | リーダーのハートビート間隔。選挙タイムアウト下限より十分小さくすること |

HotStuff のペースメーカ — `PacemakerConfig`（`hotstuff` feature）:

| キー | 既定値 | 意味 |
| --- | --- | --- |
| `base_timeout_ms` | `400` | view タイムアウト。QC が view を進めるまで、連続タイムアウトごとに倍化する |
| `max_timeout_ms` | `8000` | そのバックオフの上限 |

いずれもレイテンシ予算です。メッシュの往復時間より短いタイムアウトは不要なリーダー交代を招くので、
WAN 越しのメッシュでは大きくしてください。

## mistlib 上で動かす

ネイティブでは `MistTransport` が mistlib の `L1Transport` を包み、ディスパッチャに繋ぐための
受信側を返します。

```rust
let (transport, inbound_rx) = MistTransport::new(l1_transport);
let node = RaftNode::new(id, peers, config, runtime, Arc::new(transport), storage);
node.attach_inbound(inbound_rx);
node.start();
```

`L1Notifier` から `transport.handle_incoming(&from, &bytes)` を呼んでください。
`HotStuffMistTransport` も同じ形です。

ブラウザではネットワーク実装が JS 側にあるのが普通なので、wasm ビルドは代わりに送信コールバックを
受け取ります。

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

## ソースからのビルド

```sh
cargo test --workspace                      # 標準ビルド（Raft のみ）
cargo test --workspace --features bft       # BFT エンジン込み
cargo test --workspace --features hotstuff  # HotStuff エンジンを含む

rustup target add wasm32-unknown-unknown
cd mistlib-consensus-wasm && wasm-pack build --target web --release
```

## アーキテクチャ

Raft も、任意の HotStuff エンジンも sans-IO です。クロックもネットワークも async も持たない純粋なステートマシンを、
タイマーとイベントループを所有するドライバが包みます。

- [`docs/architecture.md`](docs/architecture.md) — クレート構成、4つの層、アダプタ、Raft 論文
  からの既知の逸脱
- [`docs/hotstuff-feature.md`](docs/hotstuff-feature.md) — `hotstuff` feature の対象、移行方法、
  関連リポジトリへの影響（英語）
- [`docs/bft-selection.ja.md`](docs/bft-selection.ja.md)、
  [`docs/bft-engine-design.ja.md`](docs/bft-engine-design.ja.md) — BFT 方式の比較と選定、
  `bft` エンジンの設計と、検査した範囲、未実装の項目
- [`docs/benchmarks.ja.md`](docs/benchmarks.ja.md) — Raft、HotStuff、`bft` エンジンを 4〜1000 台で測った比較。
  障害時の結果と再現手順を含む。Raft と `bft` の 65 台以上は学習者を加えた構成で、全員が投票する
  場合は評価用の試作で測った。Raft の 300 台と 1000 台は評価用のビルドだけで動き、標準の学習者の上限は 64 台
- [`docs/hotstuff-design.md`](docs/hotstuff-design.md) — HotStuff の投票規則、3-chain コミット、
  安全性の議論、v1 の制限

## ステータス

実験的な実装です。プロトタイプや研究には使えますが、本番向けの堅牢化はしていません。外部の
セキュリティ監査も受けていません。具体的には:

- **Raft は、相手ごとに追記を 1 つずつ送る。** 応答を待つ間に来たコマンドは、次の 1 回にまとめて送ります
  （128 件まで）。送信量は増え続けませんが、待ち時間は最大で 1 往復延びます。片道 25〜35 ms、4 ノード、毎秒 20 件では、
  1 コマンド 11 通、確定の p99 は 182 ms でした。80 ノード以上に大量のコマンドを流すと、上り 100 Mbps では送信が
  間に合わず、選挙が起きて確定が止まることがあります。
- **HotStuff は許容数以内の障害でも確定が止まりうる。** リーダーの輪番で、動作中のバリデータが 4 つ続く必要が
  あります。4 バリデータ構成では 1 つの停止で止まります。確定済みの内容は食い違いません。
- **`bft` エンジンは、止まった提案者の順番ごとに待つ。** 既定の timeout と片道 25〜35 ms の網では、確定が約 3.2 秒
  途切れます。止まった提案者が輪番で隣り合うと待ち時間は足し合わさり、16 台中 5 台の停止では約 30 秒でした。
- **Raft と HotStuff の同梱ストアはメモリ上のみ。** `MemoryStorage` / `MemoryBlockStore` は再起動を越えて残り
  ません。HotStuff ではこれは不便というだけでなく**安全性に直結**します。`last_voted_view` や
  `locked_qc` を忘れたレプリカは、再起動後に二重投票させられうるからです。本番では
  `RaftStorage` / `BlockStore` のディスク永続実装が必要です。
- **メンバー変更は運用者信頼。** `add_peer` / `remove_peer` はログを経由せず直接適用され、HotStuff には
  再構成もありません。`bft` エンジンでは、変更をログで合意します。
- **`bft` エンジンは確定済みブロックを消しません。** 起動時にすべて読みます。checkpoint は設計のみで、
  未実装です。
- **HotStuff の保存済み履歴には保持方針が必要。** 欠落ブロックは上限付きの要求と検証済みの
  祖先バッチで取得し、保留提案には件数・バイト数・ビュー範囲の上限があります。ストアは受理・認証
  済みの履歴を保持します。チェックポイントと安全な履歴削除は今後の課題で、大きな欠落では祖先を
  繰り返しダウンロードする場合があります。
- **Quorum certificate のサイズが O(n)。** Ed25519 署名のベクタです。閾値署名 / BLS 集約は
  今後の課題です。
- **受信側のフロー制御が部分的。** ワイヤメッセージにはサイズ上限がありますが、受信チャネルは
  無制限です。バリデータ単位のレート制限はブロック要求への応答のみが対象です。一般のピア単位の受信制限と
  アプリケーションコマンドの受付制御は組み込み側で行う必要があります。

API は安定しておらず、ワイヤフォーマットもリリース間で変わりえます。

## ライセンス

[Mozilla Public License 2.0](LICENSE) — 土台である
[mistlib](https://github.com/tik-choco-lab/mistlib) と同じライセンスです。
