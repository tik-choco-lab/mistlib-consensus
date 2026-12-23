# HotStuff 関連特許の調査と現行実装との照合

> English summary: a dated, technical comparison of HotStuff-related patents
> with this repository. It is not legal advice and reaches no conclusion on
> infringement, validity, or freedom to operate.

- 確認日: 2026-12-23（個別に書いた日付を除き、すべての出典に共通）
- 照合した実装: develop の commit `22d59c3`
- 対象: `ConsensusMode::Untrusted` の chained HotStuff。Raft は照合していない

この文書は技術的な照合の記録で、法的助言ではない。侵害の有無、特許の有効性、
実施の可否は判断していない。「該当」は侵害を、「相違」は非侵害を意味しない。

## 1. 要点

- 対象 4 件は、Google Patents ではいずれも米国で Active と表示される。
  USPTO の原簿では確認できていない（[6 章](#6-読めなかった資料と未確認事項)）。
- **US10713133B2 が技術的に最も近い。** 新リーダーが、知っている最上位の証明書を
  1 つだけ提案に載せて全員へ送る構成は、`propose` が `high_qc` を `justify` に
  載せて配る動作と対応する。用語の範囲によって結論が変わる要素が残る。
- **US11620195B2 も近い。** ただし請求項はロック中の証明書の送付を求め、
  現行の NewView はそれとは別の `high_qc` を送る。この差の評価は不明。
- US10747629B2 は、同じ view での 2 種類の証明書による 2 回の投票を求める。
  現行は 1 view に投票 1 回で、字義上は相違がある。
- US12381734B2 は PnS（proof of non-supermajority）などを求める。現行にはない。
- この実装を対象とする特許許諾は見つかっていない。libhotstuff の Apache-2.0
  が独立した実装に及ぶとは、条文からは読み取れない。
- 調査中に、IBM などの view change 特許群も見つかった。**日本を含む複数国で登録**
  されているため、優先して追加調査する（[2.3](#23-別ファミリーの追加調査候補)）。

## 2. 権利状況

### 2.1 対象 4 件

| 特許 | 出願日 / 登録日 | 権利者 | 状態 | 満了見込み |
| --- | --- | --- | --- | --- |
| US10713133B2 [G1][P1] | 2018-06-11 / 2020-07-14 | VMware LLC | Active。4 年次の維持費納付の記録あり（2023-12-27） | 2039-01-24 |
| US10747629B2 [G2][P2] | 2018-12-27 / 2020-08-18 | VMware LLC | Active。4 年次の維持費納付の記録あり（2024-01-31） | 2038-07-03 |
| US11620195B2 [G3][P3] | 2020-06-10 / 2023-04-04 | VMware LLC | Active。4 年次の維持費納付の記録あり（2026-09-28） | 2039-06-16 |
| US12381734B2 [G4][P4] | 2022-11-23 / 2025-08-05 | Institut Mines-Télécom | Active。維持費納付の記録はまだない | 2043-08-24 |

- 「状態」と「権利者」は Google Patents の表示による。同サイトの法的状態は推定で、
  法的な結論ではない。VMware の 3 件には、VMware, Inc. から VMware LLC への
  名称変更（効力発生 2023-11-21、reel/frame 067102/0395）が載っている。
- 「満了見込み」は、公報表紙の期間調整（順に 227、22、370、274 日）から計算した
  日付と Google Patents の表示が一致した。terminal disclaimer、維持費の不納、
  無効化があれば変わる。

### 2.2 関連・派生・各国対応

| 系統 | 関係 | 確認できた国 |
| --- | --- | --- |
| US10713133B2（公開 US20190377648A1） | 親出願 16/005,351 | 米国のみ |
| US11620195B2（公開 US20200301794A1） | 上記の継続出願 | 米国のみ |
| US10747629B2（公開 US20190377645A1） | 上記親出願の一部継続出願 | 米国のみ |
| US12381734B2（公開 US20230163973A1） | 仮出願 63/282,754（2021-11-24）の優先権を主張 | 米国のみ |

「米国のみ」は、Google Patents のファミリー欄に他国や PCT の出願がなかったという
意味で、存在しないことの証明ではない。係属中の継続出願も表示されなかったが、
Patent Center では確認できていない。

### 2.3 別ファミリーの追加調査候補

対象 4 件の引用、被引用、類似文献の欄と検索から見つけた。網羅的な調査ではない。
「予備所見」は、明記した請求項だけを読んだもの。

| 特許 | 権利者 / 状態（Google Patents） | 予備所見 |
| --- | --- | --- |
| US11809453B2、US12248496B2 [G5][G6]（国際公開 WO2022256057A1） | VMware LLC / 米国 2 件は Active、WO は Ceased | 全独立請求項を確認。view の差分値と、それに基づく署名片を求める。US11809453B2 はビットベクトル集合と集約署名も求める。いずれも現行にはなく、相違 |
| **US11250021B2、US11775556B2、US12711150B2、JP7573645B2** [G7][G8]（AU2021254870B2、CA3171999C、CN115699054B、KR103022962B1） | 米国と日本は IBM、AU は Circle Internet Group と表示 / Active | 米国 3 件と JP7573645B2 の独立請求項は[選定文書](bft-selection.ja.md#42-候補ごとの所見)で確認し、ほかの国は未精査。US11250021B2 の請求項 1 は、署名を含む view change メッセージの検証と、処理中の変更を含む new view の送信を求める。NewView 内の QC と Proposal に近い面があり、**不明** |
| US12681786B2 [G9]（EP4399857A4、JP2024535784A は Pending、ほか KR、CA） | 個人名義 / 米国は Active | 請求項 1 は、各ノードの投票の broadcast と 2f+1 票でのコミットを求める。現行は投票を次リーダーだけに送り、3-chain でコミットするため相違 |
| US11341004B2、US11809288B2、US12130714B2 [G10] | VMware LLC / Active | US11341004B2 の請求項 1 は、ネットワーク遅延上限の経過によるコミットを求める。現行にはなく相違。ほか 2 件の請求項は未確認 |
| US12229445B2 [G11] | VMware LLC / Active | 請求項 1 は、合意順序に従う再構成コマンドと wedge 手順を求める。現行の `AddPeer` / `RemovePeer` は合意を通らず相違。BFT 再構成を加えるときは再確認する |
| US11334561B2、US11341122B2 [G12] | VMware LLC / 維持費不納で失効と表示 | 請求項は未確認。回復の可否は専門家に確認する |

## 3. 利用許諾

| 対象 | 確認できたこと | 言えないこと |
| --- | --- | --- |
| libhotstuff [L1][L2] | Apache-2.0。ソースに「Copyright 2018 VMware」「Copyright 2018 Ted Yin」とある | 3 条の特許許諾は、貢献者が許諾できる請求項のうち、貢献またはその Work との組み合わせが必然的に侵害するものに限られる。独立した実装に及ぶとは書かれていない |
| VMware concord-bft [L3] | Apache-2.0 | 同上 |
| Diem [L4] | Apache-2.0 | 同上。誰がどの特許を許諾したかは確認していない |
| US12381734B2 | 特許許諾、FRAND 宣言、不主張の表明は見つからなかった。関連論文は CC BY で公開 [A2] | 許諾が存在しないとは断定できない。論文の著作権ライセンスを特許許諾とは扱わない |
| 本リポジトリ（[MPL-2.0](../LICENSE)） | 2.1 条の特許許諾は本リポジトリの貢献者によるもの | VMware や Institut Mines-Télécom の特許を許諾するものではない |

本リポジトリのソース、文書、commit メッセージを検索した範囲では、libhotstuff や
Diem からコードを移植した記述はなかった。来歴の証明ではないため、Apache-2.0 の
許諾を主張できるかは作者への確認が要る。

## 4. 独立請求項と実装の照合

判定は、請求項の文言と実装の動作を比べた技術的なもの。

- **該当**: 対応する動作が実装にある
- **相違**: 文言どおりの動作が実装にない。均等論は考慮していない
- **不明**: 用語の解釈、または実行条件によって変わる

### 4.1 照合した実装

| 要素 | 現行の動作 | 場所 |
| --- | --- | --- |
| `high_qc` | 既知で最も view が高い QC を 1 つ保存する | `hotstuff/state.rs` の `handle_qc` |
| NewView | timeout で view を 1 進め、`{ view, high_qc }` を次リーダーへ送る。NewView 自体は無署名 | `hotstuff/state.rs` の `handle_timeout`、`hotstuff/message.rs` |
| リーダー交代 | `view % n` の輪番。直前 view の QC、または `n - f` 人の NewView があれば提案する | `hotstuff/state.rs` の `leader_of`、`propose` |
| 証明書集約 | 投票は次リーダーだけに届く。次リーダーが `n - f` 個の署名を並べて QC にする。閾値署名ではない | `hotstuff/state.rs` の `collect_vote`、`hotstuff/crypto.rs` |
| ロック | QC が指すブロックの `justify` をロックする（2-chain） | `hotstuff/state.rs` の `handle_qc` |
| コミット | view が連続する 3-chain で先頭ブロックを確定する。コミット用の投票や証明書はない | `hotstuff/state.rs` の `handle_qc`、`commit_block` |

`f = (n - 1) / 3` なので、`n - f` は常に `2f + 1` 以上になる。

`locked_qc` は `high_qc` より必ず古い（初期状態の genesis を除く）。`handle_qc` は、
受け取った QC を `high_qc` の候補にし、ロックにはその QC が指すブロックの
`justify` を使うためである。外部の `BlockStore` が復元した値は、この限りではない。

### 4.2 US10713133B2（独立請求項 1、8、15）

請求項 1 は方法、8 は記憶媒体、15 は分散システム。中核の要件は共通。

| 構成要件 | 関係する要素 | 判定 | 根拠 |
| --- | --- | --- | --- |
| n 台、故障は f 台以下、2f+1 台以上で操作の実行順に合意する BFT | コミット | 該当 | `n - f` の quorum で順序付きログを確定する |
| ある操作の sequence number に合意するため、view v から v+1 へ view change する時点 | リーダー交代、NewView | 不明 | timeout で view は 1 進む。一方、正常時も投票のたびに view が進む。番号も、提案時の `height` と確定時の `sequence` に分かれ、どれが対応するか決まらない |
| v+1 の新リーダーが、単一の COMMIT certificate を含む PREPARE を生成する | `high_qc`、証明書集約 | 該当（用語は不明） | `Proposal` の `justify` は QC 1 つ。明細書の COMMIT certificate は 2f+1 個の PREPARE 投票をまとめたもので、QC と構造が近い。明細書は PBFT で説明しており、chained 方式の QC まで含むかは解釈による |
| その証明書は、新リーダーが知る最上位のもの | `high_qc` | 該当 | `propose` は保存済みの `high_qc` を使う |
| 新リーダーが他の全 replica へ送る | リーダー交代 | 該当 | `Broadcast` で自分以外の全 validator へ送る |

ロックとコミットの規則は独立請求項の要件ではない。したがって、**2-chain ロックや
3-chain コミットを変えるだけでは、この請求項との対応は変わらない。**

### 4.3 US10747629B2（独立請求項 1、8、15）

請求項 1 は方法、8 は記憶媒体、15 は分散システム。中核の要件は共通。

| 構成要件 | 関係する要素 | 判定 | 根拠 |
| --- | --- | --- | --- |
| n 台、故障は f 台以下、2f+1 台以上で合意する BFT | コミット | 該当 | 4.2 と同じ |
| view v の中で、第 1 種の COMMIT certificate を replica 間で伝える第 1 投票ラウンド | 証明書集約 | 相違 | 投票はブロックへの署名で、証明書を伴わず、次リーダーだけに届く |
| view v の第 1 種が 2f+1 個届いたら、第 2 種を伝える第 2 投票ラウンドを行う | ロック、コミット | 相違（chained への読み替えは不明） | 1 view の投票は 1 回で、QC も 1 種類。後続 view の QC が段階を兼ねる構成を、同じ view の 2 ラウンドと見られるかは解釈による |
| view v の第 2 種が 2f+1 個、所定時間内に届かなければ v+1 へ view change する | リーダー交代、NewView | 不明 | timeout で v+1 へ進む点は近い。ただし timer が測るのは view の滞在時間で、第 2 種の証明書の受信ではない |

`high_qc` に当たる単一の最上位証明書の送付は、従属請求項 2、9、16 にある。

### 4.4 US11620195B2（独立請求項 1、8、15）

請求項 1 は方法、8 は記憶媒体、15 は分散システム。リーダー以外の各正常 replica の
動作として書かれている。

| 構成要件 | 関係する要素 | 判定 | 根拠 |
| --- | --- | --- | --- |
| n 台、故障は f 台以下、2f+1 台以上で合意する BFT | コミット | 該当 | 4.2 と同じ |
| 操作 o の順序付けのための、view v から v+1 への view change の時点 | リーダー交代 | 不明 | 4.2 と同じ。timeout 後の提案は `high_qc` を延長する新しいブロックで、同じ操作の再提案とは限らない |
| 第 1 メッセージを新リーダーへ送る | NewView | 該当 | `handle_timeout` が NewView を送る |
| 2f+1 票の証明書にロック中なら、第 1 メッセージにその写しを含める | NewView、ロック、`high_qc` | 相違（「ロック」の範囲は不明） | 送るのは `high_qc` で、`locked_qc` ではない。ただし明細書のロックは、2f+1 票から証明書を作った時点で生じる。この役割は `high_qc` に近く、名前の違いだけでは評価できない |
| その応答として、複数の証明書から選ばれた単一の証明書を含む第 2 メッセージを受け取る。複数の証明書には、第 1 メッセージで届いたものを含む | `high_qc`、証明書集約 | 該当（「選択」の範囲は不明） | リーダーは NewView の QC を順に比べ、最上位の 1 つを `justify` に載せる。一覧は保持しない |

NewView を使わない正常経路では、第 1 メッセージに当たるものがない。ロックしていない
replica がいる場合の条件文の扱いも、専門家の確認が要る。

### 4.5 US12381734B2（独立請求項 1、11、12、13、22、23、24）

- 請求項 1、11、12 は順に方法、記憶媒体、システムで、中核の要件は共通。
- 請求項 13、22、23 も同じ順で、exclusivity protocol を加えたもの。
- 請求項 24 は、PnS を必要な場合だけ返す方法。

| 構成要件 | 請求項 | 関係する要素 | 判定 | 根拠 |
| --- | --- | --- | --- | --- |
| 故障が上限以下の BFT で、phase ごとにリーダーと lock certificate がある | 24 は証明書の要件を別の形で規定、ほかは共通 | リーダー交代、証明書集約 | 該当（phase と view の対応は不明） | view ごとにリーダーがいて QC が作られる。明細書は chained HotStuff にも触れている |
| lock certificate が 2t+1 個、所定時間内に届かなければ view change する | 24 以外 | NewView | 不明 | timer が測るのは view の滞在時間 |
| 各 replica が、最高 phase の報告 `(φi, φ)` と lock certificate をリーダーへ送る | すべて | NewView、`high_qc` | 該当（報告の範囲は不明） | NewView の `view` と `high_qc.view` が同じ情報を持つ。報告としての署名はない |
| リーダーが 2t+1 件の報告から最高のものを選び、その値を証明書とともに提案する | すべて | `high_qc`、リーダー交代 | 不明 | `n - f` 件で `high_qc` を使う点は近い。ただし選んだ値の再提案ではなく、それを親とする新ブロックを提案する。直前 view の QC があれば、NewView の quorum も不要 |
| 提案に `PnS(φmax, φ)` を含める | 24 以外 | 証明書集約 | 相違 | `Proposal` に `justify` 以外の証明はない |
| exclusivity protocol を行い、報告 PoE を出力する | 13、22、23 | なし | 相違 | 対応する処理がない |
| 提案後に、より高い phase の報告が届いたら、PnS をその replica へ返す | 24 | NewView | 相違 | 対応する応答がない |
| 自分の φi が提案の φmax 以下か、PnS を受け取ったときに投票する | 24 | ロック | 相違 | 投票条件は、ロック済みブロックの延長か、`justify.view` がロックより新しいこと。PnS による投票はない |
| 2t+1 票を閾値署名に集約して配り、受け取った replica が decision vote を返す | 24 | 証明書集約、コミット | 相違 | QC は個別署名の列で、decision vote はない |

### 4.6 要素別のまとめ

各欄は、その要素に関わる要件の状況を示す。「要件なし」は、独立請求項が直接
求めていないという意味。

| 要素 | US10713133B2 | US10747629B2 | US11620195B2 | US12381734B2 |
| --- | --- | --- | --- | --- |
| `high_qc` | 該当（用語は不明） | 要件なし（従属項にある） | 該当（「選択」は不明） | 不明 |
| NewView | 要件なし（従属項 2 などに関連） | 不明 | 送信は該当、中身は相違 | 報告は該当、応答は相違 |
| リーダー交代 | 送信は該当、時点は不明 | 不明 | 不明 | 不明 |
| 証明書集約 | 構造は該当、用語は不明 | 相違 | 該当（「選択」は不明） | 相違（PnS、閾値署名） |
| ロック | 要件なし（従属項にある） | 相違（読み替えは不明） | 相違（範囲は不明） | 相違（請求項 24） |
| コミット | 前提の合意のみ該当 | 相違（読み替えは不明） | 前提の合意のみ該当 | 相違（decision vote） |

## 5. 設計への示唆と専門家への確認事項

### 5.1 分離と代替方式の検討材料

次の内容は設計の出発点で、非侵害を保証しない。

- **分離**: 照合した commit `22d59c3` では、`hotstuff` モジュールが
  `mistlib-consensus-core` に常に含まれ、`mistlib-consensus-wasm` も
  `HotStuffTransport` を実装していた。記憶媒体の請求項があるため、2026-12-23 に
  ビルドの単位で分離した。Cargo feature `hotstuff` を有効にしない限り、3 つの
  クレートのビルドに HotStuff は入らない（[詳細](hotstuff-feature.md)）。
  ソースと Git 履歴、以前の commit からの成果物には残る。分離後の公開や配布の評価は、
  下の確認事項のままで、結論は出していない。照合表の対象は feature を有効にした構成。
- **代替方式**: US10713133B2 と US11620195B2 に対しては、「新リーダーが最上位の
  証明書を 1 つ選び、提案に載せて全員へ送る」手順そのものが検討対象になる。
  ロック、コミット、署名形式だけの変更では、この対応は残る。
  比較の結果と採用した方式は[選定文書](bft-selection.ja.md)に記録した。
- **回避先の重なり**: 2 ラウンド化は US11809453B2 など、PnS の追加は US12381734B2、
  view change の証拠集めは IBM の特許群と重なる可能性がある。候補ごとに照合し直す。
- **将来の変更**: [設計文書](hotstuff-design.md)が今後の課題とする閾値署名や BLS 集約、
  BFT 再構成は、上の「相違」を減らし得る。着手前にこの文書を更新する。

### 5.2 専門家に確認すること

1. US10713133B2 の COMMIT certificate と PREPARE は、chained HotStuff の QC と
   `Proposal` を含むか。輪番での view の進行は view-change に当たるか。
2. US11620195B2 の「locked onto」は、`locked_qc` ではなく `high_qc` を送る実装を含むか。
   ロックしていない場合の条件文は、方法とシステムの請求項でどう扱われるか。
3. US10747629B2 の「view v の中の 2 ラウンド」は、複数 view にまたがる段階を含むか。
   4 件について、均等論と審査経過による制限はどう働くか。
4. HotStuff 論文の初版 [A1] は 2018-03-13 に公開され、US10713133B2 の出願日
   2018-06-11 より前である。3 章は、新リーダーが最上位の commit-certificate を 1 つ
   最初の prepare に載せる手順を説明する。著者と発明者は同じ 3 人と見られる。
   米国の猶予期間（35 U.S.C. 102(b)(1)）と、他国での新規性にどう影響するか。
5. PnS の論文 [A2] は 2020-11-29 に受理され、仮出願日 2021-11-24 より前である。
   各版の開示内容と、US12381734B2 への影響はどうか。
6. ソースの公開、バイナリや wasm の配布、P2P の各参加者による実行は、それぞれ誰の
   どの行為として評価されるか。間接侵害、複数主体による実施、米国外の参加者も含む。
7. libhotstuff などの Apache-2.0 の特許許諾を、独立した実装が援用できるか。
   許諾が必要な場合、VMware LLC と Institut Mines-Télécom のどこに問い合わせるか。
8. IBM などの特許群（特に JP7573645B2）の独立請求項は現行の NewView に当たるか。
   各国の権利者と状態はどうか。
9. 調査結果を知った後の公開継続は、故意の評価にどう影響するか。公開文書に残す範囲も
   確認する。

## 6. 読めなかった資料と未確認事項

次の資料は自動アクセスで読めなかったため、内容は**未確認**。

| 資料 | 結果 | 未確認の内容 |
| --- | --- | --- |
| USPTO Maintenance Fees | HTTP 403 | 維持費の原簿と現在の有効性 |
| USPTO Patent Center / Open Data API | HTTP 403 / 401 | 審査経過、terminal disclaimer、係属中の継続出願 |
| USPTO Assignment Center | 検索画面のみ取得 | 譲渡、担保権、ライセンス登録の原簿 |
| USPTO PTAB | 確認画面で停止 | 無効審判などの有無 |
| USPTO Global Dossier | 読み込み画面のみ取得 | 各国対応出願 |
| Espacenet / European Patent Register | HTTP 403 | INPADOC ファミリーと欧州での状態 |
| WIPO PATENTSCOPE | 確認画面で停止 | PCT 出願の有無 |

ほかに、訴訟、契約による個別の許諾、J-PlatPat での日本の状態、OIN などの特許
コミュニティによる保護の有無は調べていない。

請求項は Google Patents の全文で読んだ。対象 4 件は USPTO 公報 PDF [P1]–[P4] の表紙も
確認した。公報の画像とは、US10713133B2 の請求項 1、US10747629B2 の請求項 8、
US11620195B2 の請求項 8 と 15、US12381734B2 の請求項 13、22、23、24 を見比べ、
内容の一致を確かめた。残りの独立請求項は、公報の画像とは比べていない。

次のときは、この文書を更新する: HotStuff の投票、view change、QC、ロック、コミットを
変えたとき。代替方式を採るとき。配布の範囲を変えるとき。専門家の見解を得たとき。

## 7. 出典

すべて 2026-12-23 に閲覧した。

- [G1] [US10713133B2](https://patents.google.com/patent/US10713133B2/en)
- [G2] [US10747629B2](https://patents.google.com/patent/US10747629B2/en)
- [G3] [US11620195B2](https://patents.google.com/patent/US11620195B2/en)
- [G4] [US12381734B2](https://patents.google.com/patent/US12381734B2/en)
- [G5] [US11809453B2](https://patents.google.com/patent/US11809453B2/en)、
  [WO2022256057A1](https://patents.google.com/patent/WO2022256057A1/en)
- [G6] [US12248496B2](https://patents.google.com/patent/US12248496B2/en)
- [G7] [US11250021B2](https://patents.google.com/patent/US11250021B2/en)、
  [US11775556B2](https://patents.google.com/patent/US11775556B2/en)、
  [US12711150B2](https://patents.google.com/patent/US12711150B2/en)
- [G8] [JP7573645B2](https://patents.google.com/patent/JP7573645B2/en)、
  [AU2021254870B2](https://patents.google.com/patent/AU2021254870B2/en)、
  [CA3171999C](https://patents.google.com/patent/CA3171999C/en)、
  [CN115699054B](https://patents.google.com/patent/CN115699054B/en)、
  [KR103022962B1](https://patents.google.com/patent/KR103022962B1/en)
- [G9] [US12681786B2](https://patents.google.com/patent/US12681786B2/en)、
  [WO2023035065A1](https://patents.google.com/patent/WO2023035065A1/en)、
  [EP4399857A4](https://patents.google.com/patent/EP4399857A4/en)、
  [JP2024535784A](https://patents.google.com/patent/JP2024535784A/en)
- [G10] [US11341004B2](https://patents.google.com/patent/US11341004B2/en)、
  [US11809288B2](https://patents.google.com/patent/US11809288B2/en)、
  [US12130714B2](https://patents.google.com/patent/US12130714B2/en)
- [G11] [US12229445B2](https://patents.google.com/patent/US12229445B2/en)
- [G12] [US11334561B2](https://patents.google.com/patent/US11334561B2/en)、
  [US11341122B2](https://patents.google.com/patent/US11341122B2/en)
- [P1] [USPTO 公報 10,713,133](https://image-ppubs.uspto.gov/dirsearch-public/print/downloadPdf/10713133)
- [P2] [USPTO 公報 10,747,629](https://image-ppubs.uspto.gov/dirsearch-public/print/downloadPdf/10747629)
- [P3] [USPTO 公報 11,620,195](https://image-ppubs.uspto.gov/dirsearch-public/print/downloadPdf/11620195)
- [P4] [USPTO 公報 12,381,734](https://image-ppubs.uspto.gov/dirsearch-public/print/downloadPdf/12381734)
- [L1] [libhotstuff LICENSE](https://github.com/hot-stuff/libhotstuff/blob/master/LICENSE)
- [L2] [libhotstuff hotstuff.h](https://github.com/hot-stuff/libhotstuff/blob/master/include/hotstuff/hotstuff.h)
- [L3] [concord-bft LICENSE](https://github.com/vmware/concord-bft/blob/master/LICENSE)
- [L4] [Diem LICENSE](https://github.com/diem/diem/blob/main/LICENSE)
- [A1] [arXiv:1803.05069](https://arxiv.org/abs/1803.05069)（初版は
  [v1](https://arxiv.org/abs/1803.05069v1)）
- [A2] [IACR ePrint 2020/1480](https://eprint.iacr.org/2020/1480)
