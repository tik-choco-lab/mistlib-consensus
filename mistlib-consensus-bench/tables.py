#!/usr/bin/env python3
"""Prints Markdown tables from the CSV files of run.sh: tables.py DIR"""

import csv
import statistics
import sys
from collections import defaultdict
from pathlib import Path

NAMES = {"raft": "Raft", "hotstuff": "HotStuff", "bft-proto": "試作 BFT",
         "bft": "bft エンジン"}
ORDER = list(NAMES)


def load(name):
    path = Path(sys.argv[1]) / f"{name}.csv"
    if not path.exists():
        return []
    with path.open(newline="") as file:
        return list(csv.DictReader(file))


def number(text, digits=0):
    return f"{float(text):,.{digits}f}" if text else "—"


def table(title, header, rows):
    print(f"\n### {title}\n")
    print("| " + " | ".join(header) + " |")
    print("| " + " | ".join(["---"] * len(header)) + " |")
    for row in rows:
        print("| " + " | ".join(map(str, row)) + " |")


def nodes(row):
    voters = row.get("voters", row["n"])
    return row["n"] if voters == row["n"] else f"{row['n']}（投票 {voters}）"


def cpu(row, column, digits=0):
    # Runs with --memo do not measure it.
    return number(row[column], digits) if row[column] else "—"


def seconds(row):
    return float(row["duration_ms"]) / 1000


def normal(row):
    """Columns shared by the tables of runs without faults."""
    committed = int(row["commands"]) > 0
    return [
        number(row["throughput_cps"], 1),
        *(number(row[c]) for c in ("p50_ms", "p95_ms", "p99_ms")),
        number(float(row["messages"]) / seconds(row)),
        number(float(row["bytes"]) / seconds(row) / 1024),
        number(row["max_node_out_mbps"], 2),
        number(float(row["verified"]) / seconds(row)),
        cpu(row, "cpu_pct_per_node", 2),
        cpu(row, "cpu_us_per_cmd") if committed else "—",
        number(float(row["heap_bytes_per_node"]) / 1024),
    ]


NORMAL = [
    "確定/秒", "p50 ms", "p95 ms", "p99 ms", "通/秒", "KiB/秒",
    "最大送信 Mbps", "検証/秒", "CPU %/台", "CPU µs/命令", "保持 KiB/台",
]


def without_faults():
    rows = load("scale")
    for load_name, batch, title in [
        ("Open(10)", "64", "低負荷（毎秒 10 件）"),
        ("Closed(256)", "64", "高負荷（未確定 256 件、HotStuff は 1 ブロック 64 件まで）"),
        ("Closed(256)", "256", "高負荷（未確定 256 件、HotStuff は 1 ブロック 256 件まで）"),
    ]:
        chosen = [r for r in rows if r["load"] == load_name and r["batch"] == batch]
        table(title, ["n", "方式", *NORMAL],
              [[r["n"], NAMES[r["engine"]], *normal(r)] for r in chosen])
    rows = sorted(load("large"), key=lambda r: (
        r["load"], int(r["n"]), ORDER.index(r["engine"]), int(r.get("voters", r["n"])),
        -int(r["uplink_mbps"])))
    table("80 台以上", ["n", "方式", "負荷", "上り Mbps", "計測 秒", "確定 件", *NORMAL],
          [[nodes(r), NAMES[r["engine"]], r["load"], "無制限" if r["uplink_mbps"] == "0" else
            r["uplink_mbps"], number(seconds(r)), r["commands"], *normal(r)] for r in rows])
    table("命令の間隔と Raft の追記", ["n", "件/秒", "方式", "確定/秒", "p50 ms", "p99 ms", "通/命令"],
          [[r["n"], r["load"][5:-1], NAMES[r["engine"]], number(r["throughput_cps"], 1),
            number(r["p50_ms"]), number(r["p99_ms"]), number(r["msgs_per_cmd"])]
           for r in load("load")])


RECOVERS = ("crash-leader", "crash", "isolate", "partition", "restart", "restart-all")


def spread(values):
    """Median and maximum over the seeds; `停止` if one never recovered."""
    if any(v == "" for v in values):
        return f"停止 {sum(v == '' for v in values)}/{len(values)}"
    values = [float(v) for v in values]
    if len(values) == 1:
        return number(values[0])
    return f"{number(statistics.median(values))} / {number(max(values))}"


def faults():
    groups = defaultdict(list)
    for name in ("faults", "large-faults"):
        for row in load(name):
            key = (row["fault"], row["placement"], int(row["n"]), ORDER.index(row["engine"]),
                   int(row.get("voters", row["n"])), row["timeout_ms"] != "default",
                   row["duration_ms"], row["uplink_mbps"], row["faulty"])
            groups[key].append(row)
    titles = defaultdict(list)
    for (fault, placement, *_), rows in sorted(groups.items()):
        first = rows[0]
        progress = {r["progressing_nodes"] for r in rows}
        stalled = [p for p in progress if p.split("/")[0] != p.split("/")[1]]
        timeout = first["timeout_ms"]
        titles[(fault, placement)].append([
            nodes(first), NAMES[first["engine"]],
            "既定" if timeout == "default" else f"{timeout} ms", first["faulty"], len(rows),
            spread([r["recovery_ms"] for r in rows]) if fault in RECOVERS else "—",
            number(max(float(r["max_gap_ms"]) for r in rows)),
            number(statistics.median(float(r["throughput_cps"]) for r in rows), 1),
            number(max(float(r["p99_ms"] or 0) for r in rows)),
            sum(int(r["violations"]) for r in rows),
            ("停止 " + " ".join(sorted(stalled))) if stalled else "進行",
            sum(int(r.get("evil_proposals", 0)) for r in rows) if "bft" == first["engine"] else "—",
            sum(int(r.get("evidence", 0)) for r in rows),
            sum(int(r.get("halted", 0)) for r in rows),
            f"{seconds(first):g} 秒",
        ])
    for (fault, placement), rows in titles.items():
        table(f"{fault}（{placement}）",
              ["n", "方式", "timeout", "故障数", "試行", "復旧 ms（中央値 / 最大）",
               "最長の空白 ms", "確定/秒", "p99 ms", "不一致", "終盤 5 秒", "偽の提案", "証拠の報告",
               "自分で停止", "計測"], rows)


def persist():
    table("保存の待ち時間（計算）", ["n", "負荷", "1 回の保存 ms", "確定/秒", "p50 ms", "p95 ms", "p99 ms",
                            "保存/秒/台", "保存 KiB/秒/台"],
          [[r["n"], r["load"], f"{persist_us(r) / 1000:g}", number(r["throughput_cps"], 1),
            *(number(r[c]) for c in ("p50_ms", "p95_ms", "p99_ms")),
            number(int(r["persists"]) / seconds(r) / int(r["n"]), 1),
            number(int(r["persisted_bytes"]) / seconds(r) / int(r["n"]) / 1024, 1)]
           for r in load("persist")])


def persist_us(row):
    words = row["args"].split()
    return int(words[words.index("--persist-us") + 1])


def recover():
    table("ファイル保存からの起動（実時計）", ["検証者", "確定済みブロック", "ms", "ログ MiB"],
          [[r["n"], number(r["heights"]), number(r["ms"]), number(float(r["log_bytes"]) / 2**20, 1)]
           for r in load("recover")])


def long():
    table("故障後 400 秒までの計測", ["n", "方式", "配置", "故障数", "上り Mbps", "計測 秒", "確定 件",
                             "最長の空白 ms", "不一致"],
          [[r["n"], NAMES[r["engine"]], r["placement"], r["faulty"],
            "無制限" if r["uplink_mbps"] == "0" else r["uplink_mbps"], number(seconds(r)),
            r["commands"], number(r["max_gap_ms"]), r["violations"]] for r in load("long")])


def heal():
    groups = defaultdict(list)
    for r in load("heal"):
        groups[(int(r["n"]), r["engine"])].append(r)
    rows = []
    for (n, engine), group in groups.items():
        # A run that never recovered counts as longer than any other.
        times = sorted(float(r["recovery_ms"] or "inf") for r in group)
        shown = [number(t) if t < float("inf") else "回復せず" for t in
                 (statistics.median_low(times), times[int(len(times) * 0.9)], times[-1])]
        rows.append([n, NAMES[engine], len(group), *shown, sum(t > 5000 for t in times),
                     sum(int(r["violations"]) for r in group)])
    table("分断からの回復（乱数 60 通り）",
          ["n", "方式", "試行", "中央値 ms", "90% ms", "最大 ms", "5 秒超", "不一致"], rows)


def live():
    table("実時計", ["n", "方式", "未確定", "確定/秒", "p50 ms", "p95 ms", "p99 ms", "通/命令",
                  "検証/命令", "保存/命令", "CPU µs/命令", "使用コア", "最大 RSS MiB", "全台一致"],
          [[nodes(r), NAMES[r["engine"]] + ("、ファイル" if r.get("store") == "file" else ""),
            r["load"][7:-1], number(r["throughput_cps"]),
            *(number(r[c], 2) for c in ("p50_ms", "p95_ms", "p99_ms")), number(r["msgs_per_cmd"], 1),
            number(r["verify_per_cmd"], 1), number(r.get("persists_per_cmd"), 1),
            number(r["cpu_us_per_cmd"]), number(r["cpu_cores"], 1),
            number(float(r["peak_rss_kib"]) / 1024), "はい" if r["agree"] == "true" and r.get("halted", "0") == "0"
            else "いいえ"]
           for r in load("live")])


without_faults()
faults()
long()
heal()
persist()
live()
recover()
