#!/usr/bin/env python3
"""Prints Markdown tables from the CSV files of run.sh: tables.py DIR"""

import csv
import statistics
import sys
from collections import defaultdict
from pathlib import Path

NAMES = {"raft": "Raft", "hotstuff": "HotStuff", "bft-proto": "試作 BFT"}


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
        number(row["cpu_pct_per_node"], 2),
        number(row["cpu_us_per_cmd"]) if committed else "—",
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
        ("Closed(256)", "64", "高負荷（未確定 256 件、1 ブロック 64 件まで）"),
        ("Closed(256)", "256", "高負荷（未確定 256 件、1 ブロック 256 件まで）"),
    ]:
        chosen = [r for r in rows if r["load"] == load_name and r["batch"] == batch]
        table(title, ["n", "方式", *NORMAL],
              [[r["n"], NAMES[r["engine"]], *normal(r)] for r in chosen])
    rows = sorted(load("large"), key=lambda r: (
        r["load"], int(r["n"]), r["engine"], -int(r["uplink_mbps"])))
    table("100 台以上", ["n", "方式", "負荷", "上り Mbps", "計測 秒", "確定 件", *NORMAL],
          [[r["n"], NAMES[r["engine"]], r["load"], "無制限" if r["uplink_mbps"] == "0" else
            r["uplink_mbps"], number(seconds(r)), r["commands"], *normal(r)] for r in rows])
    table("命令の間隔と Raft の追記", ["n", "件/秒", "方式", "確定/秒", "p50 ms", "p99 ms", "通/命令"],
          [[r["n"], r["load"][5:-1], NAMES[r["engine"]], number(r["throughput_cps"], 1),
            number(r["p50_ms"]), number(r["p99_ms"]), number(r["msgs_per_cmd"])]
           for r in load("load")])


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
    for row in load("faults"):
        key = (row["fault"], row["placement"], row["duration_ms"], int(row["n"]),
               row["engine"], row["timeout_ms"], row["faulty"])
        groups[key].append(row)
    titles = defaultdict(list)
    for key, rows in sorted(groups.items(), key=lambda g: (g[0][:4], -ord(g[0][4][0]), g[0][5])):
        fault, placement, duration, n, engine, timeout, faulty = key
        progress = {r["progressing_nodes"] for r in rows}
        stalled = [p for p in progress if p.split("/")[0] != p.split("/")[1]]
        titles[(fault, placement)].append([
            n, NAMES[engine], "既定" if timeout == "default" else f"{timeout} ms", faulty, len(rows),
            spread([r["recovery_ms"] for r in rows])
            if fault in ("crash-leader", "crash", "isolate", "partition") else "—",
            number(max(float(r["max_gap_ms"]) for r in rows)),
            number(statistics.median(float(r["throughput_cps"]) for r in rows), 1),
            number(max(float(r["p99_ms"] or 0) for r in rows)),
            sum(int(r["violations"]) for r in rows),
            ("停止 " + " ".join(sorted(stalled))) if stalled else "進行",
            f"{int(duration) // 1000} 秒",
        ])
    for (fault, placement), rows in titles.items():
        table(f"{fault}（{placement}）",
              ["n", "方式", "timeout", "故障数", "試行", "復旧 ms（中央値 / 最大）",
               "最長の空白 ms", "確定/秒", "p99 ms", "不一致", "終盤 5 秒", "計測"], rows)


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
                  "検証/命令", "CPU µs/命令", "使用コア", "最大 RSS MiB", "全台一致"],
          [[r["n"], NAMES[r["engine"]], r["load"][7:-1], number(r["throughput_cps"]),
            *(number(r[c], 2) for c in ("p50_ms", "p95_ms", "p99_ms")), number(r["msgs_per_cmd"], 1),
            number(r["verify_per_cmd"], 1), number(r["cpu_us_per_cmd"]), number(r["cpu_cores"], 1),
            number(float(r["peak_rss_kib"]) / 1024), "はい" if r["agree"] == "true" else "いいえ"]
           for r in load("live")])


without_faults()
faults()
long()
heal()
live()
