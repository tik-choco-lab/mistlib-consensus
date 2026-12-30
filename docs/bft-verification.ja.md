# bft エンジンの検証記録

> English summary: a repeatable run of every check of the `bft` engine, with the
> commands, results and raw logs, and which test covers which fault. The method
> and its limits are in chapter 10 of [bft-engine-design.ja.md](bft-engine-design.ja.md).

- 実行日: 2026-12-25。[2026-12-30 に一部を再実行](#命令の再送と署名を直した後2026-12-30)
- 対象: コミット `1a16378811b1091ded548e8280c56b2f1cf28168`（Rust のソースに変更なし）
- 環境: Linux x86_64、rustc 1.94.0、wasm-pack 0.15.1、Firefox
- 結果: **すべて期待どおり**。ログには実行したコマンド、出力、終了コードが入っている

各検査の考え方と、検査できていない項目は
[設計文書の 10 章](bft-engine-design.ja.md#10-検査の記録)にある。

## 再実行

```sh
mistlib-consensus-core/bft-verify/run.sh 出力先 [群...]
```

群を省くとすべて実行し、1 つでも失敗すれば終了コードが 0 以外になる。`deep` は約 5 GB の
メモリ、`browser` は wasm-pack と Firefox を使う。

## 結果

| 群 | 内容 | 結果 | ログ |
| --- | --- | --- | --- |
| `default` | 既定の構成のビルドと全試験 | 成功 | [default.log](bft-verification/2026-12-25/default.log) |
| `bft` | `--features bft` の全試験と動作例 | 成功 | [bft.log](bft-verification/2026-12-25/bft.log) |
| `all-features` | 全 feature の全試験 | 成功 | [all-features.log](bft-verification/2026-12-25/all-features.log) |
| `lint` | 書式と、警告をエラーにした clippy（wasm32 を含む） | 成功 | [lint.log](bft-verification/2026-12-25/lint.log) |
| `model` | エンジン実物のモデル検査 3 本 | 違反なし | [model.log](bft-verification/2026-12-25/model.log) |
| `deep` | 深いモデル検査 3 本。仮想メモリの上限は約 12 GB | 違反なし | [deep.log](bft-verification/2026-12-25/deep.log) |
| `browser` | Firefox での保存の試験と、4 台の合意と再起動 | 2 件成功 | [browser.log](bft-verification/2026-12-25/browser.log) |
| `faults` | わざと入れた 9 種の誤りの検出 | 9 種とも検出 | [faults.log](bft-verification/2026-12-25/faults.log) |

同じコミットは CI でも成功した
（[実行 51765067648](https://github.com/tik-choco-lab/mistlib-consensus/actions/runs/51765067648)）。
CI は `deep` と `faults` を実行しない。

### 命令の再送と署名を直した後（2026-12-30）

命令の再送と署名を直し、二重投票の試験を乱数 20 通りに広げたコミット
`ad7ff1a7b2efba200ac499aa81187aab5974973e` で、4 群を動かし直した。ソースの変更はなく、すべて終了コード 0。

| 群 | 結果 | ログ |
| --- | --- | --- |
| `default` | 88 件成功 | [default.log](bft-verification/2026-12-30/default.log) |
| `bft` | 132 件成功。`double_votes_are_reported_with_proof` を含む | [bft.log](bft-verification/2026-12-30/bft.log) |
| `model` | 3 本とも違反なし | [model.log](bft-verification/2026-12-30/model.log) |
| `deep` | 3 本とも違反なし | [deep.log](bft-verification/2026-12-30/deep.log) |

モデル検査が調べた状態の数は、どの深さでも 2026-12-25 と同じ。

```sh
mistlib-consensus-core/bft-verify/run.sh docs/bft-verification/2026-12-30 default bft model deep
```

記録したときは、時間を縮めるため、ビルド先（`CARGO_TARGET_DIR`）を分けて `default`、`bft` と `model`、`deep` を
並列に動かした。ログのビルド先のパスは `TARGET_DIR` に置き換えた。

## 障害と試験の対応

すべて `tests/bft_sim/main.rs` のシミュレーションで、`bft.log` に結果がある。合意が割れないことと、
正しい検証者が矛盾する署名を出さないことは、どの試験でも常に調べている。

| 障害 | 主な試験 | 進行性の確認 |
| --- | --- | --- |
| 二重投票 | `double_votes_are_reported_with_proof`、`faulty_validators_neither_split_nor_stop_the_cluster` | 攻撃が続く間も確定し、証拠を報告する |
| 悪意あるリーダー | `faulty_validators_neither_split_nor_stop_the_cluster`、`a_silent_leader_costs_one_round` | `n = 4` から `7` で確定する。沈黙だけなら 4 秒未満 |
| 遅延、欠落、重複 | `chaos_is_safe_and_ends_when_the_network_recovers` | 通信の回復後に確定する |
| 切断、分断 | `a_minority_partition_waits_and_catches_up`、`an_even_partition_stops_and_resumes` | 少数側は待ち、回復後に追いつく |
| 再接続 | `flapping_links_only_delay` | 切断と再接続を 30 回繰り返した後に確定する |
| クラッシュ、再起動 | `crashes_around_every_write_never_cause_a_second_vote`、`a_restart_of_everyone_keeps_what_was_locked`、`a_restart_of_everyone_does_not_strand_nodes_in_different_rounds` | 全員が再起動しても確定する |
| 上の組み合わせ | `properties::any_schedule_is_safe_and_recovers`（乱数で 96 通り） | 通信の回復後に確定する |

秒数は仮想の時計での値で、実機の性能ではない。

### 停止した提案者が連続する場合

2026-12-27 にコミット `391304b` で追加の試験
`five_consecutive_stopped_proposers_delay_the_next_commit` を実行し、成功した。上の `bft.log` には含まれない。

| 項目 | 結果 |
| --- | --- |
| 条件 | 16 台中、輪番で連続する 5 台が停止。timeout は既定値、通信の遅延は 0 |
| 確定が途切れた時間 | 仮想の時計で 30,000 ms（3,000 + 4,500 + 6,000 + 7,500 + 9,000） |
| 稼働する 11 台の確定履歴 | すべて一致 |

```sh
cargo test --locked -p mistlib-consensus-core --features bft --test bft_sim five_consecutive
```

`bft` は既定で無効なので、`cargo test --workspace --locked` ではこの試験は動かない。
CI は `--features bft` を付けた全試験で実行する。

## わざと入れた誤り

`mistlib-consensus-core/bft-verify/faults` のパッチを、ソースの写しに 1 つずつ当てた。パッチを
当てない写しでは、同じ試験がすべて通る。

| パッチ | 失敗したモデル検査 | 失敗したシミュレーション | ほか |
| --- | --- | --- | --- |
| `ignore-lock` | 2 | 0 | |
| `release-lock-by-old-quorum` | 1 | 0 | |
| `send-before-persist` | 3 | 3 | |
| `precommit-not-persisted` | 3 | 8 | |
| `quorum-2f-plus-1` | 0 | 0 | 定足数の重なりの単体試験 1 |
| `quorum-not-adopted` | 1 | 13 | |
| `round-entry-not-persisted` | 0 | 1 | |
| `signature-not-compared` | 0 | 5 | |
| `skip-round-on-f-votes` | 0 | 3 以上 | 300 秒の上限で打ち切り。それまでに 3 件が失敗 |

- ロックの 2 種は、`bft/engine.rs` の規則と `bft/safety.rs` の独立した確認の両方を壊している。
- シミュレーションはロックの誤りも定足数の誤りも見つけない。投票規則を変えるときは、
  `model` と `faults` も実行する。
- パッチが当たらない、またはコンパイルできないときも `faults` は失敗する。エンジンの変更に
  合わせてパッチを直す。
