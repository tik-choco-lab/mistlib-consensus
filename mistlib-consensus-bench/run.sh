#!/usr/bin/env bash
# Runs the comparison and writes one CSV per group. See docs/benchmarks.ja.md.
#   mistlib-consensus-bench/run.sh OUTPUT_DIR [JOBS] [GROUP...]
# Groups: scale load large faults long heal live. Without a list, all of them run.
# `large` takes about 40 minutes, the others a few minutes each with 12 jobs.
set -euo pipefail
out=$(mkdir -p "${1:?usage: run.sh OUTPUT_DIR [JOBS] [GROUP...]}" && cd "$1" && pwd)
jobs=${2:-8}
shift $(($# < 2 ? $# : 2))
groups=("$@")
((${#groups[@]})) || groups=(scale load large faults long heal live)
cd "$(dirname "$0")/.."
cargo build --release --locked -p mistlib-consensus-bench --features hotstuff
export BENCH=${CARGO_TARGET_DIR:-target}/release/mistlib-consensus-bench

small="4 7 10 16 31 64"
bft="hotstuff bft-proto"

scale() {
  for n in $small; do
    for e in raft $bft; do
      echo "sim --engine $e --n $n --rate 10 --duration-ms 30000"
      echo "sim --engine $e --n $n --window 256"
    done
    for e in $bft; do
      echo "sim --engine $e --n $n --window 256 --batch 256"
    done
  done
}

# How the Raft core reacts when commands arrive faster than one round trip.
load() {
  for n in 4 16; do
    for rate in 10 15 20 50 100; do
      for e in raft $bft; do
        echo "sim --engine $e --n $n --rate $rate --retry-ms 30000"
      done
    done
  done
}

# The Raft core rejects more than 64 voters.
large() {
  # Longest first, so that the parallel jobs finish together.
  for load in "--rate 10" "--window 256"; do
    echo "sim --engine bft-proto --n 1000 $load --duration-ms 5000"
    echo "sim --engine hotstuff --n 1000 $load --duration-ms 4000 --uplink-mbps 0"
    echo "sim --engine hotstuff --n 1000 $load --duration-ms 120000"
    # Ten seconds are too short for HotStuff here, its timeouts grow to 8 s.
    echo "sim --engine hotstuff --n 300 $load --duration-ms 60000"
    echo "sim --engine bft-proto --n 300 $load"
    for e in $bft; do
      echo "sim --engine $e --n 300 $load --uplink-mbps 0"
      echo "sim --engine $e --n 100 $load"
      echo "sim --engine $e --n 100 $load --uplink-mbps 0"
    done
  done
}

faults() {
  local common n e f timeout seed
  for n in 100 64 31 16 10 7 4; do
    f=$(((n - 1) / 3))
    for e in $bft raft; do
      [[ $e == raft && $n -gt 64 ]] && continue
      common="sim --engine $e --n $n --rate 10"
      for seed in 1 2 3 4 5; do
        [[ $n -gt 64 && $seed -gt 1 ]] && continue
        echo "$common --fault crash-leader --seed $seed --duration-ms 28000"
        echo "$common --fault isolate --seed $seed --duration-ms 28000"
        echo "$common --fault partition --seed $seed --duration-ms 28000"
      done
      echo "$common --fault crash --duration-ms 58000"
      if [[ $e == raft ]]; then
        echo "$common --fault forge --duration-ms 28000"
        continue
      fi
      echo "$common --fault crash --spread --duration-ms 58000"
      for seed in 1 2 3; do
        [[ $n -gt 64 && $seed -gt 1 ]] && continue
        for fault in equivocate bad-signature slow; do
          echo "$common --fault $fault --spread --seed $seed --duration-ms 28000"
        done
      done
      echo "$common --fault fork --faulty $((f + 1)) --duration-ms 28000"
    done
    # The same first timeout as HotStuff's default.
    common="sim --engine bft-proto --n $n --rate 10 --timeout-ms 400"
    for seed in 1 2 3 4 5; do
      [[ $n -gt 64 && $seed -gt 1 ]] && continue
      echo "$common --fault crash-leader --seed $seed --duration-ms 28000"
    done
    echo "$common --fault crash --duration-ms 58000"
    echo "$common --fault crash --spread --duration-ms 58000"
  done
}

# Tells "never commits" from "waits longer than the runs of `faults`".
long() {
  local crash="--rate 10 --fault crash --duration-ms 400000"
  for n in 16 31 64; do
    for e in $bft; do
      echo "sim --engine $e --n $n $crash"
    done
    echo "sim --engine hotstuff --n $n $crash --spread"
  done
  for n in 4 7 10; do
    echo "sim --engine hotstuff --n $n $crash"
    echo "sim --engine hotstuff --n $n $crash --spread"
  done
  # Sends to dead peers use the uplink here. A transport that drops them at
  # once behaves like an unlimited uplink.
  for n in 31 64; do
    echo "sim --engine raft --n $n --rate 10 --fault crash --duration-ms 58000 --uplink-mbps 0"
  done
}

# Rare slow recoveries after a partition only show with many seeds.
heal() {
  for n in 10 16; do
    for e in raft $bft; do
      for seed in {1..60}; do
        echo "sim --engine $e --n $n --rate 10 --fault partition --seed $seed --duration-ms 48000"
      done
    done
  done
}

# Real threads compete for the cores, so these run one at a time.
live() {
  for n in $small 100 300 1000; do
    for e in raft $bft; do
      [[ $e == raft && $n -gt 64 ]] && continue
      echo "live --engine $e --n $n --window 1 --duration-ms 5000"
      echo "live --engine $e --n $n --window 256 --duration-ms 5000"
    done
  done
}

one() {
  local id=$1
  shift
  "$BENCH" "$@" >"$PARTS/$id" || echo "failed: $*" >&2
}
export -f one

for group in "${groups[@]}"; do
  PARTS=$(mktemp -d)
  export PARTS
  mode=sim parallel=$jobs
  [[ $group == live ]] && mode=live parallel=1
  start=$SECONDS
  "$group" | nl -ba -nrz -w5 | xargs -P "$parallel" -L1 bash -c 'one "$@"' _
  {
    "$BENCH" "$mode" --n 4 --window 1 --warmup-ms 500 --duration-ms 100 --header | head -1
    cat "$PARTS"/*
  } >"$out/$group.csv"
  rm -r "$PARTS"
  echo "$group: $(($(wc -l <"$out/$group.csv") - 1)) runs in $((SECONDS - start)) s"
done
