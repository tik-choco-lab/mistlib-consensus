#!/usr/bin/env bash
# Runs the comparison and writes one CSV per group, plus environment.txt with
# what is needed to repeat it. See docs/benchmarks.ja.md.
#   mistlib-consensus-bench/run.sh OUTPUT_DIR [JOBS] [GROUP...]
# Simulated: large large-faults long faults heal load persist
# Timed, on a quiet machine: scale live recover
# ENGINES="raft bft" limits the runs to those engines.
# Without a list, all of them run. A 1000-node run takes minutes. Finished runs
# are kept in the target directory, so a second call with the same code goes on
# where the first one stopped. File stores go there too.
set -euo pipefail
out=$(mkdir -p "${1:?usage: run.sh OUTPUT_DIR [JOBS] [GROUP...]}" && cd "$1" && pwd)
jobs=${2:-8}
shift $(($# < 2 ? $# : 2))
groups=("$@")
((${#groups[@]})) || groups=(large large-faults long faults heal load persist scale live recover)
cd "$(dirname "$0")/.."
cargo build --release --locked -p mistlib-consensus-bench --features hotstuff,bft,raft-eval-learners
export BENCH=${CARGO_TARGET_DIR:-target}/release/mistlib-consensus-bench
# Identifies the measured code even if it was not committed yet.
source=$(git ls-files -co --exclude-standard -- '*.rs' '*Cargo.toml' Cargo.lock rust-toolchain.toml |
  LC_ALL=C sort | xargs sha256sum | sha256sum | cut -d' ' -f1)
export PARTS=${CARGO_TARGET_DIR:-target}/bench-runs/${source:0:16}
mkdir -p "$PARTS"

small="4 7 10 16 31 64"
engines="raft hotstuff bft"

scale() {
  for n in $small; do
    for e in $engines; do
      echo "sim --engine $e --n $n --rate 10 --duration-ms 30000"
      echo "sim --engine $e --n $n --window 256"
    done
    # The bft engine puts everything that waits into a block.
    echo "sim --engine hotstuff --n $n --window 256 --batch 256"
  done
}

# How the Raft core reacts when commands arrive faster than one round trip.
load() {
  for n in 4 16; do
    for rate in 10 15 20 50 100; do
      for e in $engines; do
        echo "sim --engine $e --n $n --rate $rate --retry-ms 30000"
      done
    done
  done
}

# Raft and bft stop at 64 voters. Beyond that they run with learners, for Raft
# only up to 64 without the raft-eval-learners feature, and the
# prototype shows what voting by everyone would cost. Longest runs first.
large() {
  local load e
  echo "sim --engine bft-proto --n 1000 --rate 10 --warmup-ms 1000 --duration-ms 2000"
  echo "sim --engine bft-proto --n 1000 --window 256 --duration-ms 5000"
  for load in "--window 256" "--rate 10"; do
    echo "sim --engine raft --n 1000 --voters 16 $load --duration-ms 5000 --uplink-mbps 0"
  done
  # Raft elects leaders again and again here, so few commands get through. As
  # long as HotStuff below.
  echo "sim --engine raft --n 1000 --voters 16 --window 256 --duration-ms 120000"
  echo "sim --engine raft --n 300 --voters 16 --window 256 --duration-ms 60000"
  for load in "--rate 10" "--window 256"; do
    echo "sim --engine hotstuff --n 1000 $load --duration-ms 2000 --uplink-mbps 0"
    echo "sim --engine hotstuff --n 1000 $load --duration-ms 120000"
    # Ten seconds are too short for HotStuff here, its timeouts grow to 8 s.
    echo "sim --engine hotstuff --n 300 $load --duration-ms 60000"
    echo "sim --engine bft-proto --n 300 $load"
    echo "sim --engine bft --n 1000 --voters 16 $load --duration-ms 5000"
    for e in hotstuff bft-proto; do
      echo "sim --engine $e --n 300 $load --uplink-mbps 0"
      echo "sim --engine $e --n 100 $load"
      echo "sim --engine $e --n 100 $load --uplink-mbps 0"
    done
    echo "sim --engine bft --n 300 --voters 16 $load"
    echo "sim --engine bft --n 100 --voters 64 $load"
    echo "sim --engine bft --n 100 --voters 16 $load"
    echo "sim --engine raft --n 100 --voters 64 $load"
    echo "sim --engine raft --n 80 --voters 16 $load"
    echo "sim --engine raft --n 100 --voters 16 $load"
    echo "sim --engine raft --n 100 --voters 16 $load --uplink-mbps 0"
    echo "sim --engine raft --n 300 --voters 16 $load"
    echo "sim --engine raft --n 300 --voters 16 $load --uplink-mbps 0"
    echo "sim --engine raft --n 1000 --voters 16 $load --duration-ms 5000"
  done
}

# Checks agreement and progress from 100 nodes on, not CPU time. The uplink is
# unlimited where all vote, or HotStuff would stall without any fault.
large-faults() {
  local common e n fault duration
  for e in bft-proto hotstuff; do
    common="sim --engine $e --n 1000 --rate 10 --memo --uplink-mbps 0 --timeout-ms 400"
    common+=" --warmup-ms 1000 --fault-ms 1500 --heal-ms 3000"
    # The prototype sends millions of messages per second here.
    common+=" --duration-ms $([[ $e == hotstuff ]] && echo 40000 || echo 5000)"
    for fault in "equivocate --spread" partition crash-leader "bad-signature --spread"; do
      echo "$common --fault $fault"
    done
  done
  for n in 1000 300 100; do
    duration=$((n == 1000 ? 13000 : 28000))
    for fault in crash-leader restart "crash --spread" "equivocate --spread"; do
      echo "sim --engine bft --n $n --voters 16 --rate 10 --fault $fault --duration-ms $duration"
      [[ $fault == equivocate* ]] && continue
      echo "sim --engine raft --n $n --voters 16 --rate 10 --fault $fault --duration-ms $duration"
    done
  done
  for e in bft-proto hotstuff; do
    common="sim --engine $e --n 300 --rate 10 --memo --uplink-mbps 0 --duration-ms 28000"
    for fault in "equivocate --spread" "slow --spread" isolate partition crash-leader \
      "crash --spread" "bad-signature --spread" "fork --faulty 100"; do
      echo "$common --fault $fault"
    done
  done
}

faults() {
  local common n e fault seed seeds
  for n in 100 64 31 16 10 7 4; do
    for e in $engines bft-proto; do
      # The prototype stands in for bft where that does not go.
      if ((n == 100)); then
        [[ $e == hotstuff || $e == bft-proto ]] || continue
      elif [[ $e == bft-proto ]]; then
        continue
      fi
      common="sim --engine $e --n $n --rate 10"
      seeds="1 2 3 4 5"
      ((n == 100)) && common+=" --memo" seeds=1
      for seed in $seeds; do
        for fault in crash-leader isolate partition restart restart-all; do
          [[ $e == bft-proto && $fault == restart* ]] && continue
          echo "$common --fault $fault --seed $seed --duration-ms 28000"
        done
        [[ $e == raft || $seed -gt 3 ]] && continue
        for fault in equivocate bad-signature slow; do
          echo "$common --fault $fault --spread --seed $seed --duration-ms 28000"
        done
      done
      echo "$common --fault crash --duration-ms 58000"
      if [[ $e == raft ]]; then
        echo "$common --fault forge --duration-ms 28000"
        continue
      fi
      echo "$common --fault crash --spread --duration-ms 58000"
      echo "$common --fault fork --faulty $(((n - 1) / 3 + 1)) --duration-ms 28000"
      [[ $e == hotstuff ]] && continue
      # The same first timeout as HotStuff's default.
      for seed in $seeds; do
        echo "$common --timeout-ms 400 --fault crash-leader --seed $seed --duration-ms 28000"
      done
      echo "$common --timeout-ms 400 --fault crash --spread --duration-ms 58000"
    done
  done
}

# Tells "never commits" from "waits longer than the runs of `faults`".
long() {
  local crash="--rate 10 --fault crash --duration-ms 400000" n
  for n in 64 31 16; do
    echo "sim --engine bft --n $n $crash"
    echo "sim --engine hotstuff --n $n $crash"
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
    for e in $engines; do
      for seed in {1..60}; do
        echo "sim --engine $e --n $n --rate 10 --fault partition --seed $seed --duration-ms 48000"
      done
    done
  done
}

# What a slow disk does to the bft engine, which waits for every write.
persist() {
  for n in 4 16; do
    for us in 0 1000 5000 20000; do
      echo "sim --engine bft --n $n --rate 10 --persist-us $us"
      echo "sim --engine bft --n $n --window 256 --persist-us $us"
    done
  done
}

# Real threads compete for the cores, so these run one at a time.
live() {
  local n e extra window
  for n in $small 100 300 1000; do
    for e in $engines bft-proto; do
      ((n <= 64)) && [[ $e == bft-proto ]] && continue
      extra=
      [[ $n -gt 64 && ($e == bft || $e == raft) ]] && extra=" --voters 16"
      for window in 1 256; do
        echo "live --engine $e --n $n$extra --window $window --duration-ms 5000"
        if [[ $e == bft && $n -le 31 ]]; then
          echo "live --engine $e --n $n --window $window --duration-ms 5000 --store STORE"
        fi
      done
    done
  done
}

# Opening a file store after a restart.
recover() {
  for heights in 1000 10000 50000; do
    for n in 4 16; do
      echo "recover --heights $heights --n $n --store STORE"
    done
  done
}

one() {
  local group=$1 name result store
  shift
  name=$*
  result=$PARTS/$group/${name// /_}
  [[ ! -e $result ]] || return 0
  store=$result.store.$$
  if "$BENCH" "${@/#STORE/$store}" >"$result.running"; then
    # Machine-specific paths do not belong into the results.
    sed "s|$store|STORE|g" "$result.running" >"$result.done"
    mv "$result.done" "$result"
  else
    echo "failed: $*" >&2
  fi
  [[ ! -d $store ]] || rm -rf "${store:?}"
}
export -f one

# The runs of a group, without the engines that were not asked for.
plan() {
  [[ -n ${ENGINES:-} ]] || { "$1"; return; }
  "$1" | { grep -E -- "--engine (${ENGINES// /|}) " || true; }
}

run_pool() {
  local parallel=$1 group line start=$SECONDS
  shift
  for group in "$@"; do
    mkdir -p "$PARTS/$group"
    plan "$group" | sed "s/^/$group /"
  done | xargs -r -P "$parallel" -L1 bash -c 'one "$@"' _
  for group in "$@"; do
    {
      case $group in
        recover) echo "heights,n,ms,log_bytes" ;;
        live) "$BENCH" live --window 1 --warmup-ms 500 --duration-ms 100 --header | head -1 ;;
        *) "$BENCH" sim --warmup-ms 500 --duration-ms 100 --header | head -1 ;;
      esac
      # Fails if a run is missing.
      plan "$group" | while read -r line; do cat "$PARTS/$group/${line// /_}" || exit 1; done
    } >"$out/$group.csv"
    echo "$group: $(($(wc -l <"$out/$group.csv") - 1)) runs"
  done
  echo "$* took $((SECONDS - start)) s, $parallel at a time" | tee -a "$out/environment.txt"
}

{
  echo
  echo "date: $(date -u +%Y-%m-%dT%H:%MZ)"
  echo "groups: ${groups[*]}${ENGINES:+ (only $ENGINES)}"
  changes=$(git status --porcelain -- '*.rs' '*Cargo.*')
  echo "commit: $(git rev-parse HEAD)${changes:+ plus changes}"
  echo "source_sha256: $source"
  rustc --version
  uname -srm
  grep -m1 '^model name' /proc/cpuinfo 2>/dev/null || true
  echo "logical cpus: $(getconf _NPROCESSORS_ONLN)"
  echo "load average before: $(cut -d' ' -f1-3 /proc/loadavg 2>/dev/null)"
  echo "store on: $(stat -f -c %T "$PARTS" 2>/dev/null)"
  "$BENCH" calibrate
} >>"$out/environment.txt"

simulated=() timed=()
for group in "${groups[@]}"; do
  case $group in
    scale | live | recover) timed+=("$group") ;;
    *) simulated+=("$group") ;;
  esac
done
((${#simulated[@]} == 0)) || run_pool "$jobs" "${simulated[@]}"
for group in ${timed[@]+"${timed[@]}"}; do
  parallel=1
  [[ $group == scale ]] && parallel=$((jobs < 4 ? jobs : 4))
  run_pool "$parallel" "$group"
done
