#!/usr/bin/env python3
"""Checks that recorded simulations can be repeated.

check.py DIR BENCH [COUNT] [JOBS]  runs COUNT rows again, spread over all files
check.py DIR --against OTHER       compares the runs that two directories share

Everything but CPU time and memory has to be equal. Rows with 300 or more
nodes take minutes, so only --against covers them."""

import csv
import subprocess
import sys
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

VARYING = {"cpu_us_per_cmd", "cpu_pct_per_node", "heap_bytes_per_node", "peak_rss_kib", "args"}
INPUTS = ("engine", "n", "seed", "load", "batch", "payload", "delay_ms", "uplink_mbps",
          "timeout_ms", "duration_ms", "fault", "faulty", "placement")


def key(name, row):
    # Old files list neither the arguments nor the voters.
    return (name, *(row[k] for k in INPUTS), row.get("voters", row["n"]),
            "--persist-us" in row.get("args", "") and row["args"])


def rows(directory):
    for path in sorted(Path(directory).glob("*.csv")):
        with path.open(newline="") as file:
            for row in csv.DictReader(file):
                if row.get("mode") == "sim":
                    yield path.name, row


def differences(a, b):
    return [k for k in a if k in b and k not in VARYING and a[k] != b[k]]


def report(results):
    bad = [r for r in results if r[2]]
    for name, args, columns in bad:
        print(f"differs: {name}: {args}: {' '.join(columns)}")
    print(f"{len(results) - len(bad)} of {len(results)} runs are identical")
    return 1 if bad or not results else 0


def against(directory, other):
    known = {key(name, row): row for name, row in rows(other)}
    results, alone = [], 0
    for name, row in rows(directory):
        old = known.get(key(name, row))
        alone += not old
        if old:
            results.append((name, f"{row['engine']} n={row['n']} {row.get('args', '')}",
                            differences(row, old)))
    print(f"{alone} runs exist only in {directory} and were not compared")
    for engine in sorted({r[1].split()[0] for r in results}):
        chosen = [r for r in results if r[1].split()[0] == engine]
        print(f"{engine}: {sum(not r[2] for r in chosen)} of {len(chosen)} identical")
    return report(results)


def repeat(directory, bench, count, jobs):
    chosen = [(name, row) for name, row in rows(directory) if int(row["n"]) < 300]
    chosen = chosen[::max(1, len(chosen) // count)]

    def run(item):
        name, row = item
        line = subprocess.run([bench, "sim", *row["args"].split(), "--header"],
                              check=True, capture_output=True, text=True).stdout
        return name, row["args"], differences(row, next(csv.DictReader(line.splitlines())))

    with ThreadPoolExecutor(jobs) as pool:
        return report(list(pool.map(run, chosen)))


if len(sys.argv) < 3:
    sys.exit(__doc__)
if sys.argv[2] == "--against":
    sys.exit(against(sys.argv[1], sys.argv[3]))
numbers = [int(a) for a in sys.argv[3:5]] + [40, 8][len(sys.argv[3:5]):]
sys.exit(repeat(sys.argv[1], sys.argv[2], *numbers))
