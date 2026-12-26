# 代替 BFT 方式の比較と選定

> English summary: this document selects the Tendermint voting algorithm, with
> optional parts removed, as the BFT engine (now the `bft` feature), and records the
> alternatives and the patent research behind that choice. The engine design is
> in [bft-engine-design.ja.md](bft-engine-design.ja.md). This is not legal advice.

- 確認日: 2026-12-23（出典の閲覧日も同じ）
- 状態: 方式を選定し、既定で無効な `bft` feature として実装した。性能は
  [比較評価](benchmarks.ja.md)で測った。**実機ではまだ測っていない**。
  [4.5](#45-実装前に専門家へ確認すること) の 1〜3 は専門家に依頼すると決めた。
  **依頼の送付は見送り、見解は得ていない**
- 前提の調査: [HotStuff 関連特許の調査](hotstuff-patents.ja.md)

特許に関する記述は、請求項の文言と設計の技術的な比較で、法的助言ではない。
侵害の有無、特許の有効性、実施の可否は判断していない。

## 1. 結論

**Tendermint の投票規則を使い、任意の要素を外した構成を採用する。**

- 投票とロックの規則は、2018 年の論文の Algorithm 1 [T3] に従う。定足数の書き方、round の
  移動、休止などには差がある。差の一覧と、公開された証明が使える理由は
  [設計 3.5 節](bft-engine-design.ja.md#35-論文との差)に示す。
- リーダー交代の条件に、証明書を新リーダーへ集めることを含まない。HotStuff、PBFT、
  IBFT 系の特許請求項が多く集まる部分に当たる。ただし、遅れたノードへの再送では
  定足数の票をまとめて送るため、近い点は残る（[4.3](#43-採用案と請求項の照合)）。
- 提案者が高さと round ごとに交代する。悪意のある提案者が居座れない。
- 定足数に届かない側の分断では round が進まない。送る命令がなければ合意も動かない。
  接続が不安定で、タブが休止するブラウザ環境に向く。

第 2 候補は 1999 年版の PBFT とする。採用案に専門家の確認で問題が見つかったとき、
設計したエンジン境界の上で差し替える。

残る主なリスクは**永続化と再起動の手順**で、Ant Group 系の請求項と近い
（[4.3](#43-採用案と請求項の照合)）。確認の前に実装したため、公開する
既定ビルドには入れない。確認の結果によっては設計を直す。

既定のビルドは Raft のままとし、HotStuff も比較用の feature として残す。

## 2. 求める条件

| 条件 | 内容 |
| --- | --- |
| 規模 | 検証者 4〜16 台を当面の設計対象とする。観戦者などの非投票ピアは数えない |
| 通信 | WebRTC などの直接接続。一部の組だけつながらないことがあり、遅延のばらつきが大きい |
| 参加者 | ブラウザのタブが休止、再読み込み、消滅する。端末の交代も多い |
| 故障 | `n` 台のうち `f = floor((n - 1) / 3)` 台までのビザンチン故障 |
| 実行環境 | native と `wasm32-unknown-unknown`。永続化は非同期の IndexedDB を含む |
| 保守 | 少人数で実装、検査できること。公開された証明と、参照できる仕様があること |

規模が小さいので、全員への投票による `O(n^2)` 通信は受け入れられる。
通信量の削減より、規則の少なさと復旧のしやすさを優先する。

## 3. 方式の比較

### 3.1 一覧

すべて部分同期で `n >= 3f + 1`（HoneyBadger は非同期、Hashgraph は別モデル）。
「片道」は、正しいリーダーの提案から確定までの、理論上のメッセージ遅延の数。

| 方式 | 片道 | 通常時の通信量 | リーダー交代 | この環境での評価 |
| --- | --- | --- | --- | --- |
| **Tendermint** [T1][T2][T3] | 3 | `O(n^2)` | 時間切れで次の round へ。証明書の収集なし | **採用**。規則が少なく、復旧と通常動作が同じ仕組み |
| PBFT（1999 年版）[B1] | 3 | `O(n^2)` | `2f+1` 件の VIEW-CHANGE を NEW-VIEW に収める | 第 2 候補。交代の処理と検証が重い。安定リーダーの遅延工作に別の対策が要る |
| IBFT 2.0 / QBFT [Q1][Q2] | 3 | `O(n^2)` | ROUND-CHANGE に準備済みの証拠を載せて集める | 交代の手順が PBFT と同じ特許群に近い。Tendermint に対する利点が小さい |
| chained HotStuff（現行） | 7 | `O(n)` / view | NewView の最上位 QC を次リーダーが提案に載せる | 小規模では線形通信の利点が小さく、確定まで長い。特許は別文書のとおり |
| HotStuff-2 [H1]、Jolteon [H2] | 5 前後 | `O(n)`、交代時は最大 `O(n^2)` | 最上位の証明書をリーダーへ送る、または証明書付きの timeout | 遅延は縮むが、証明書を選んで提案に載せる構造が残る |
| SBFT [S1] | 条件による | `O(n)` | 収集役と二重の経路 | 閾値署名と鍵の共同生成が要り、参加者変更のたびに重い |
| Streamlet [S2] | 複数 epoch | `O(n^3)`（echo あり） | 時計に合わせた epoch | 規則は最少。ただし時計の同期と固定長の epoch が前提で、遅延のばらつきに弱い |
| Simplex [S3] | 3 | `O(n^2)` | ダミーブロックの公証で次へ | 有力。公開が 2023 年と新しく、2018〜2022 年出願の特許に対する先行資料としては使いにくい |
| HoneyBadger [S4] | 多い | 多い | リーダーなし | 時間の仮定が不要。閾値暗号と鍵の共同生成が要り、小規模には過剰 |
| DAG 系（Narwhal/Bullshark など）[D1][D2] | 多い | 多い | 種類による | 大量の命令に向く。少量の操作では、保持する証明書と常時の通信が負担 |
| Hashgraph、Algorand、Avalanche | — | — | — | 参加者の多い公開網向け。Hashgraph と Avalanche には存続中の特許があり [P9]、小さな固定集合で選ぶ理由がない |

片道 7 は、現行の chained 方式で、4 つの提案と 3 回の投票を順に待つため。
HotStuff-2 と Jolteon の値は、数え方と条件で変わる。

### 3.2 上位 3 方式の詳しい比較

通常時に 1 高さを確定するメッセージ数を、`n` から計算した値で比べる（自分宛てを除く）。

| 観点 | Tendermint | PBFT | chained HotStuff（現行） |
| --- | --- | --- | --- |
| メッセージ数、`n = 4` | 27 | 24 | 1 view あたり約 6、確定まで 4 提案分 |
| メッセージ数、`n = 16` | 495 | 480 | 1 view あたり約 30 |
| 操作がないとき | 止められる | 止められる | 確定を進めるため空ブロックが要る |
| 提案者の検閲 | 交代で抜ける。最大 `f` 回続く | 安定リーダーなので別の監視が要る | 輪番で抜ける |
| 応答性 | 正常時は通信速度で進む。交代時は timeout を待つ | 交代の開始に timeout が要る | 正常時は通信速度で進む |
| 少数側の分断 | round が進まない | view change を送り続ける | timeout で view が進み続ける |
| 参加者変更 | 高さの境目で切り替えられる | 進行中の複数の番号と checkpoint の扱いが要る | 進行中の 3-chain をまたぐ |
| 固有の規則 | 投票 2 種、ロック、validValue | 左に加え checkpoint、水位、view change | QC、ロック、3-chain、pacemaker |
| 弱点 | 票が全員へ届く仕組みが活性に必要 | view change の実装誤りが起きやすい | 祖先ブロックの復旧が複雑 |

Tendermint の弱点は、票の再送を設計に含めて補う
（[設計 4 章](bft-engine-design.ja.md#4-票とブロックを届ける仕組み)）。
この仕組みは再接続の復旧も兼ねるので、余分な部品にはならない。

### 3.3 独自案と、採らない理由

独自の合意規則を 2 案検討した。どちらも採らない。

**独自案 A: 全員集計型の round 変更。** リーダーが NEW-VIEW を作る代わりに、各検証者が
署名付き ROUND-CHANGE を全員へ送り、各自が `n - f` 件を集めて次の候補を計算する。

- 差異: PBFT と違い、交代の証拠をまとめる特定の役がない。
- 安全性の根拠: `v` が確定していれば、`v` を準備した正しい検証者が `n - 2f` 台以上いる。
  どの `n - f` 件にも、そのうち `n - 3f >= 1` 台が入る。最も新しい準備済みの値を
  選べば、必ず `v` になる。
- 採らない理由: `v` が未確定なら、集めた組が人によって違い、候補が割れる。
  決着には提案者か共通の乱数が要り、結局リーダー方式へ戻る。活性の証明もない。
  準備済みの証拠を載せた交代メッセージは IBM などの請求項とも近い。

**独自案 B: Raft と確定の共同署名。** Raft のログに対し、各検証者が 1 つの番号に
生涯 1 回だけ署名し、`n - f` 個の署名がそろった項目を確定とする。

- 差異: 既存の Raft を使い、BFT の round、ロック、交代の規則を持たない。
- 安全性の根拠: `n - f` 個の組 2 つは、正しい検証者を 1 台以上共有する。
  その検証者は同じ番号に 1 回しか署名しないので、2 つの値は確定しない。
- 採らない理由: 票が割れた番号は、やり直す規則がないため**永久に止まる**。
  悪意のある 1 台が Raft リーダーになり、違う項目を配るだけで起こせる。
  やり直しを許すとロックの規則が要り、Tendermint と同じになる。
  改ざんの検出には使えるので、Raft の監査機能としての検討余地はある。

独自規則は、既存方式より有利な点が示せず、証明と検査の負担が増える。
「独自である」ことは特許と重ならない根拠にもならない。

## 4. 特許の調査

### 4.1 調べ方と限界

- Google Patents で、存続表示、日付、請求項を確認した。4.2 と 4.3 に挙げた公報は、
  表の注記があるものを除き、請求項 1 の原文を読んだ。IBM の US3 件と PBFT の特許は、
  全独立請求項を読んだ。
- 各国の原簿、審査経過、訴訟は確認していない。Google Patents の「Active」は推定。
- 請求項を挙げていない方式を「特許なし」とは扱わない。公開前の出願は見つけられない。
- 先行公開があることは、請求項が無効であることの証明ではない。

### 4.2 候補ごとの所見

| 候補 | 確認した特許 | 所見 |
| --- | --- | --- |
| PBFT の基本 | **US6671821B1**（MIT）[P1]。Expired、満了表示 2022-05-28 | 独立請求項 10 は、指定した master、`3F+1` 台、3 段階の交換による順序合意。**基本部分の特許は満了表示**で、論文は 1999 年に公開 |
| PBFT の交代 | IBM の **US11250021B2、US11775556B2、US12711150B2、JP7573645B2** [P2]。Active | view change メッセージの受信、処理中の変更の特定と検証、それを含む new view の送信を求める独立請求項がある。US のものは署名の証拠も求める。**日本でも登録**。1999 年版の手順と近く、重なりの評価は不明 |
| PBFT の交代 | 漢陽大学の US12164380B2 [P3]。Active | 請求項 1 は、時間切れで始まる 2 段階の view change。広く、PBFT と近い |
| PBFT の復旧 | Ant 系の **US10977135B2、US10938750B2、US10922195B2、US11347598B2** [P4]。Active。関連する日本特許 JP6731123B1、JP6880227B2 も Active | PRE-PREPARE と `Q-1` 件の PREPARE の保存、再起動後の COMMIT や view change の送信。US10977135B2 と JP6731123B1 の請求項 1（primary 側）は**再起動を要件にせず**、保存と COMMIT の送信などを求める。JP6880227B2 の請求項 1（backup 側）は、保存したメッセージに基づく COMMIT の送信を求め、再起動は従属請求項 8 にある |
| PBFT の欠落票 | Ant 系の **US10803052B2、US11036721B2、US11397725B2** [P5]。Active。日本は JP6727630B2 | view change の timer より先に切れる timer と、欠落票の要求。JP6727630B2 の請求項 1 も同じ構成で、受け取った COMMIT が `2f+1` 個以上ならブロックを有効と決める |
| PBFT の遅延復帰 | Ant 系の US10666778B1、US10725843B2 [P6]。Active | view change 中のノードが、`Q` 件の一致した番号の通知を受けて通常動作へ戻る |
| IBFT / QBFT | 方式自体を対象とする特許は見つからず | 交代の証拠を集めるため、上の「PBFT の交代」と同じ確認が要る |
| HotStuff 系 | VMware の US10713133B2 など 4 件 | [別文書](hotstuff-patents.ja.md)。HotStuff-2 と Jolteon も、最上位の証明書を提案に載せる要素が残る |
| **Tendermint** | Tendermint 関係の組織による合意方式の特許は見つからず。第三者の **CN110012100B** [P7]。Active、中国 | 請求項 1 は、prevote と precommit の後、**合意した precommit の証明書を次の高さの提案に付ける**。Tendermint の LastCommit と近い |
| Simplex、Streamlet、DAG 系 | 方式自体を対象とする特許は見つからず | 検索は簡易。採る場合は改めて調べる |
| 2 回通信の方式 | US12681786B2 [P8]。Active | 通常時の通信が 2 段階だけの方式。提案、prevote、precommit の 3 段階とは異なる |

### 4.3 採用案と請求項の照合

採用案の要素ごとに、最も近い請求項と、設計上の違いを示す。

- **相違**: 請求項の動作が、設計の手順として存在しない。均等論は考えていない
- **不明**: 用語の解釈で変わる、または動作が近い

2026-12-25 に、`bft` feature の実装と照らし直した。設計時の説明では足りなかった 5 か所は、
評価を「不明」に改めたか、近い点を書き足した（表の †）。同じ日に、未精査だった [P4] と [P5] の
日本特許 3 件の請求項 1 を読み、4.2 に書き足した。評価は変えていない。

| 要素 | 近い請求項 | 評価 | 設計で決めたこと |
| --- | --- | --- | --- |
| round の交代 | US11620195B2、US12381734B2（証明書を新リーダーへ送る）、[P2]、US12164380B2 | 相違。US11620195B2 と US12381734B2 は**不明な点が残る** † | 交代専用のメッセージはなく、各自の timeout で次へ進む。提案は証明書の到着を待たない。ただし、`Status` で遅れが分かった相手には、最新の POL とブロックを 1 組で送る（`ValidBlock`）。相手が次の提案者なら、結果として証明書が届く |
| 再提案 | US10713133B2（新リーダーが、最上位の COMMIT 証明書を 1 つ含む PREPARE を全員へ送る） | 相違。ただし**不明な点が残る** | 提案が持つのは値と `valid_round` の番号だけ。票は、投票した本人が通常時から全員へ送る。欠けた票は、提案者に限らず誰からでも補う。† 補うときは `q` 個の票をまとめて送り、提案者が送り手になることもある |
| 2 回の投票 | US10747629B2（2 種類の証明書を順に交わし、時間切れで view change） | 相違。語の範囲は不明 | 投票は個別に送り、票を進める条件に証明書の交換を含まない。† 再送では、`q` 個の票の組（`Quorum`）を送る |
| 次の高さへの引き継ぎ | CN110012100B | 相違 | **次の提案に前の高さの証明書を載せない**。確定証明はブロックとは別に保存し、遅れたピアへ渡す |
| 欠落票の補充 | [P5] | **不明。近い** † | 状態の通知は、round や高さの変化と、合意の timer から独立した一定周期で行い、相手が不足を判断して送る。ただし周期（500 ms）は最初の propose timeout（2 秒）より短い。`Status` には、足りない POL の round を伝える欄（`wanted_quorum`）もある。「先に切れる timer による要求」と重なり得る |
| 遅延復帰 | [P6]、CN116846912A（Pending） | 相違 | 検証できる確定証明 1 件で追いつく。`Q` 件の通知を待つ状態も、交代メッセージもない |
| **永続化と再起動** | [P4] | **不明。最も近い** | 送信前に、自分の署名済み投票と、ロックの根拠となる prevote を保存する。再起動後は、保存済みの投票をそのまま再送する。† **prevote の保存後、precommit の保存前に止まった場合は、保存した `q` 個の prevote から、再起動後に precommit を作って送ることがある。** US10938750B2 と US10922195B2 の「保存した票を読み、それに基づいて COMMIT を送る」と近い。US10977135B2 と JP6731123B1 は、再起動しない通常の動作でも近い |
| 参加者変更 | US10693957B2（追加と有効化の 2 取引と view change）、US12229445B2（wedge）、US11665067B2（構成変更サービス） | 相違。US11665067B2 は不明な点が残る | 1 つの命令で、確定した高さの次から切り替える。停止点の別合意、外部の構成サービス、view change はない |

永続化は、安全性のために省けない（[設計 6 章](bft-engine-design.ja.md#6-永続化と復元)）。
省く、または名前を変えることを特許対策にはしない。

再起動後に、保存した prevote を precommit の根拠に使わず、票を集め直すこともできる。安全性は
変わらないが、復旧が遅れ、票の保存自体は残る。これだけで重なりがなくなるとは言えないため、
専門家の見解を得てから決める。

### 4.4 先に公開されていた資料

専門家の検討材料として、特許の優先日より前の公開資料を記録する。

| 要素 | 公開資料 | 比べる特許の優先日 |
| --- | --- | --- |
| 提案者がロックの証明を提案に載せる | 2014 年の Tendermint 文書 [T1]（"includes a proof-of-lock in the proposal"） | US10713133B2 ほか: 2018-06-11 |
| prevote / precommit、票の gossip、輪番 | [T1]、2016 年 6 月の学位論文 [T2] | 同上 |
| 前の高さの precommit を次のブロックに載せる | [T2] 3.3.2 節の LastCommit | CN110012100B: 2019-04-09 |
| 合意の write-ahead log と、中断した段階からの再開 | [T2]、公開リポジトリの 2016-01-18 の commit [T4] | US10977135B2 ほか: 2019-03-18 |
| 相手の状態に合わせた票の再送 | [T2] 4.2.2 節 | US10803052B2 ほか: 2018-11-07 |
| 高さの境目での検証者変更 | [T2]（`H` の変更を `H + 1` から反映） | US10693957B2: 2019-09-05 |
| 安定 checkpoint、view change、NEW-VIEW | PBFT 論文、1999 年 [B1] | [P2]: 2020-04-17 |

[T1] の配布 PDF の作成日は 2016-10-04 で、「This is from 2014」という注記がある。
2014 年当時の公開日と内容は、別の記録での確認が要る。

### 4.5 実装前に専門家へ確認すること

優先順に並べる。1 と 2 の回答が出るまで、公開する既定ビルドに BFT エンジンを入れない。

1. 永続化と再起動の手順は、[P4] とその日本の対応特許にどう当たるか。4.4 の資料は
   どう評価されるか。保存した prevote から precommit を作る経路をなくすと、評価は変わるか。
2. `valid_round` の番号と、別に届く prevote の組は、US10713133B2 の「単一の COMMIT
   証明書を含む PREPARE」に当たるか。`ValidBlock` が次の提案者へ届くことは、
   US11620195B2 の証明書の送付に当たるか。
3. 状態の通知に応じた票の再送は、[P5] の要求と応答に当たるか。特に、propose timeout より
   短い周期と、`wanted_quorum` の欄をどう見るか。
4. PBFT へ切り替える場合、[P2] の JP7573645B2 と 1999 年版の手順の重なりをどう見るか。
5. ソース公開、wasm の配布、各参加者による実行は、それぞれどう評価されるか。

**依頼の可否（2026-12-25 に決定）**

| 項目 | 決定 | 理由 |
| --- | --- | --- |
| 1 永続化と再起動 | 依頼する。最優先 | 保存は安全性のために省けない。再起動を要件にしない請求項 1 もあるため、precommit を作る経路をなくすだけでは結論が出ない |
| 2 `valid_round` と `ValidBlock` | 依頼する | 違いの説明が「含む」「送る」の解釈に依存する。票を中継して届ける動作は、再提案の検証に要る |
| 3 状態の通知と再送 | 依頼する | 周期は変えられるが、再送はなくせない。周期や `wanted_quorum` を変えれば足りるかは、請求項の解釈による |

- 1〜3 は同じ実装を扱うので、1 回の依頼にまとめる。4 と 5 の依頼は、この決定に含まない。
- 日本と米国の両方の請求項を対象にする。
- 見解を得るまで、`bft` は既定で無効のままとし、設計も変えない。先に直すと、効果が
  分からないまま復旧を遅くするおそれがある。
- 依頼先、費用、時期は未定。見解を得たら、公開してよい範囲を専門家に確かめてから、
  4.3、この節、設計の [3.5](bft-engine-design.ja.md#35-論文との差)、[4.2](bft-engine-design.ja.md#42-再送)、
  [6.2](bft-engine-design.ja.md#62-再起動) を直す。

**停止した提案者を待つ timeout の短縮は保留する。**

[評価 4.2](benchmarks.ja.md#42-許容数の停止が続くとき)では、16 台中、輪番で連続する 5 台が
停止すると、既定値の `bft` で確定が最長 30.5 秒（約 30 秒）途切れた。
代替 BFT の実装承認は[短縮案](bft-engine-design.ja.md#34-liveness-の条件)には及ばない。
専門家への確認依頼の送付を見送り、見解は得ていない。特許リスクを抑えるため、短縮案は未実装のままとし、
既定で無効な feature としても先に実装しない。
特許の専門家の見解を得て、短縮案について [4.3 の請求項との照合](#43-採用案と請求項の照合)を
やり直してから、実装の検討を再開する。

## 5. 選定の理由

| 観点 | Tendermint を選ぶ理由 | 受け入れる不利 |
| --- | --- | --- |
| 特許リスク | 証明書を集めることを交代の条件にしない。主要な要素に 2014〜2016 年の公開資料がある | 永続化と再送は近い特許が残る。リスクが無いとは言えない |
| 安全性 | 公開の証明 [T3] に加え、4〜5 台の固定構成で TLA+ のモデル検査が公開されている [T5] | 論文との差と実装は、別に根拠と検査が要る（[設計 3.5 節](bft-engine-design.ja.md#35-論文との差)、[10 章](bft-engine-design.ja.md#10-検査の記録)） |
| 性能 | 確定まで片道 3 回。現行の 7 回より少ない。計測では、低負荷の遅延は HotStuff の約半分 | 通信量は `O(n^2)`。停止した提案者の順番ごとに timeout を待つ。既定値では、16 台中、輪番で連続する 5 台が止まると約 30 秒途切れた（[計測](benchmarks.ja.md#42-許容数の停止が続くとき)） |
| 複雑性 | 投票規則は 1 ページに収まる。高さごとに独立し、祖先の木を持たない | 票の再送が必須になる |
| 保守性 | 仕様と Apache-2.0 の参照実装が今も更新されている [T6] | 参照実装は Go。Rust で独立に書く |

CometBFT のコードは移植せず、論文と仕様から独立に実装する。Apache-2.0 の特許許諾が
独立した実装に及ぶとは扱わない。「Tendermint」の名称の利用条件も、公開前に確認する。

次のときは選定をやり直す。

- 専門家の確認で、採用案に避けられない問題が見つかった
- 検証者が 16 台を超える用途が決まった
- 実機の計測で、票の再送や署名検証が目標に届かなかった

[比較評価](benchmarks.ja.md)では、選定をやり直す結果は出ていない。ただしシミュレーションと
1 台の計算機での結果で、実機の計測と専門家の確認は残っている。

## 6. 出典

- [T1] Jae Kwon, [Tendermint: Consensus without Mining](https://tendermint.com/static/docs/tendermint.pdf), draft v0.6
- [T2] Ethan Buchman, [Tendermint: Byzantine Fault Tolerance in the Age of Blockchains](https://atrium.lib.uoguelph.ca/xmlui/bitstream/handle/10214/9769/Buchman_Ethan_201606_MAsc.pdf), 2016-06
- [T3] Buchman, Kwon, Milosevic, [The latest gossip on BFT consensus](https://arxiv.org/abs/1807.04938), v1 2018-07-13、v3 2019-11-22
- [T4] [tendermint/tendermint `consensus/wal.go` の最初の commit 26f0e2bc2d](https://github.com/tendermint/tendermint/commit/26f0e2bc2d)
- [T5] [CometBFT の accountability 仕様と TLA+ モデル](https://github.com/cometbft/cometbft/tree/main/spec/light-client/accountability)
- [T6] [CometBFT](https://github.com/cometbft/cometbft)
- [B1] Castro, Liskov, [Practical Byzantine Fault Tolerance](https://www.usenix.org/legacy/events/osdi99/full_papers/castro/castro_html/node4.html), OSDI 1999
- [Q1] [IBFT 2.0](https://arxiv.org/abs/1909.10194)
- [Q2] [The Istanbul BFT Consensus Algorithm](https://arxiv.org/abs/2002.03613)、[QBFT 仕様](https://entethalliance.org/specs/qbft/v1/)
- [H1] [HotStuff-2](https://eprint.iacr.org/2023/397)
- [H2] [Jolteon and Ditto](https://arxiv.org/abs/2106.10362)
- [S1] [SBFT](https://arxiv.org/abs/1804.01626)
- [S2] [Streamlet](https://eprint.iacr.org/2020/088)
- [S3] [Simplex Consensus](https://eprint.iacr.org/2023/463)
- [S4] [The Honey Badger of BFT Protocols](https://eprint.iacr.org/2016/199)
- [D1] [Narwhal and Tusk](https://arxiv.org/abs/2105.11827)
- [D2] [Bullshark](https://arxiv.org/abs/2201.05677)
- [P1] [US6671821B1](https://patents.google.com/patent/US6671821B1/en)
- [P2] [US11250021B2](https://patents.google.com/patent/US11250021B2/en)、[US11775556B2](https://patents.google.com/patent/US11775556B2/en)、[US12711150B2](https://patents.google.com/patent/US12711150B2/en)、[JP7573645B2](https://patents.google.com/patent/JP7573645B2/ja)
- [P3] [US12164380B2](https://patents.google.com/patent/US12164380B2/en)
- [P4] [US10977135B2](https://patents.google.com/patent/US10977135B2/en)、[US10938750B2](https://patents.google.com/patent/US10938750B2/en)、[US10922195B2](https://patents.google.com/patent/US10922195B2/en)、[US11347598B2](https://patents.google.com/patent/US11347598B2/en)、[JP6731123B1](https://patents.google.com/patent/JP6731123B1/ja)、[JP6880227B2](https://patents.google.com/patent/JP6880227B2/ja)
- [P5] [US10803052B2](https://patents.google.com/patent/US10803052B2/en)、[US11036721B2](https://patents.google.com/patent/US11036721B2/en)、[US11397725B2](https://patents.google.com/patent/US11397725B2/en)、[JP6727630B2](https://patents.google.com/patent/JP6727630B2/ja)
- [P6] [US10666778B1](https://patents.google.com/patent/US10666778B1/en)、[US10725843B2](https://patents.google.com/patent/US10725843B2/en)、[CN116846912A](https://patents.google.com/patent/CN116846912A/en)
- [P7] [CN110012100B](https://patents.google.com/patent/CN110012100B/en)
- [P8] [US12681786B2](https://patents.google.com/patent/US12681786B2/en)
- [P9] [US9646029B1（Hashgraph）](https://patents.google.com/patent/US9646029B1/en)、[US11816094B2（Avalanche の基礎）](https://patents.google.com/patent/US11816094B2/en)。請求項は未精査
- 参加者変更: [US10693957B2](https://patents.google.com/patent/US10693957B2/en)、[US12229445B2](https://patents.google.com/patent/US12229445B2/en)、[US11665067B2](https://patents.google.com/patent/US11665067B2/en)
