#!/usr/bin/env bash
# Checks that the default build leaves the HotStuff engine out, and that the
# same check finds it once `--features hotstuff` is on. Needs both targets of
# rust-toolchain.toml. See docs/hotstuff-feature.md.
#   mistlib-consensus-core/default-build-check.sh OUTPUT_DIR
# Writes default.log and hotstuff.log. Exits with 0 only if both are as expected.
set -uo pipefail
out=$(mkdir -p "${1:?usage: default-build-check.sh OUTPUT_DIR}" && cd "$1" && pwd) || exit 2
cd "$(dirname "$0")/.." || exit 2
root=$PWD
tmp=$(mktemp -d) || exit 2
trap 'rm -rf "$tmp"' EXIT
export CARGO_TERM_COLOR=never
native=x86_64-unknown-linux-gnu
wasm=wasm32-unknown-unknown
# The four builds run at the same time and share the processors.
jobs=$(($(getconf _NPROCESSORS_ONLN) / 4))
((jobs > 0)) || jobs=1
export CARGO_BUILD_JOBS=$jobs

# Local paths do not belong in a published log.
clean() { sed -u -e "s#$tmp#<tmp>#g" -e "s#$root#.#g" -e "s#$HOME#~#g"; }

header() {
  echo "date:   $(date -u +%Y-%m-%dT%H:%M:%SZ)"
  echo "commit: $(git rev-parse HEAD)"
  echo "changed sources: $(git status --porcelain -- '*.rs' '*.toml' Cargo.lock | wc -l)"
  echo "rustc:  $(rustc --version)"
}

# Shows a command, runs it and records its exit code.
run() {
  local code
  printf '\n$ %s\n' "$*"
  "$@" 2>&1
  code=$?
  echo "[exit $code]"
  return "$code"
}

# The dependency-tree check of the CI step "Check that the default build leaves
# both BFT engines out". Keep the packages and targets the same as there.
trees() {
  local package target tree found code=0
  printf '\n== default dependency trees\n'
  for package in mistlib-consensus-{core,native,wasm,bench}; do
    for target in "$native" "$wasm"; do
      tree=$(cargo tree --locked -p "$package" --target "$target" \
        -e normal,features --prefix none) || return 1
      if found=$(grep -E '^ed25519-dalek |^mistlib-consensus-[a-z]+ feature "(hotstuff|bft)"' <<<"$tree"); then
        printf '%s, %s: BFT engine found\n%s\n' "$package" "$target" "$found"
        code=1
      else
        echo "$package, $target: no BFT engine"
      fi
    done
  done
  return "$code"
}

# artifacts CONFIG PACKAGE TARGET: builds into an empty target directory and
# inspects the core crate's .d and .rlib.
artifacts() {
  local config=$1 package=$2 target=$3 dir deps features=() d rlib sources names dalek verdict=mixed
  dir=$tmp/$config-$target
  deps=$dir/$target/release/deps
  [[ $config == default ]] || features=(--features "$config")
  printf '\n== %s, %s\n' "$package" "$target"
  run env CARGO_TARGET_DIR="$dir" cargo build --locked --release \
    -p "$package" --target "$target" "${features[@]}" || return 1

  d=("$deps"/mistlib_consensus_core-*.d)
  rlib=("$deps"/libmistlib_consensus_core-*.rlib)
  # A missing file, or one that does not show the Raft code either, proves nothing.
  if ((${#d[@]} != 1 || ${#rlib[@]} != 1)) ||
    ! grep -q 'src/state\.rs' "${d[0]}" || ! grep -aq 'RaftState' "${rlib[0]}"; then
    echo "-> cannot inspect the core .d and .rlib"
    return 1
  fi
  sources=$(grep -c 'src/hotstuff/' "${d[0]}")
  names=$(grep -ao '8hotstuff[0-9]*[a-z_]*' "${rlib[0]}" | wc -l)
  dalek=$(find "$deps" -name 'libed25519_dalek-*.rlib' | wc -l)
  printf '\n.d lines naming src/hotstuff/:       %s\n' "$sources"
  grep -o '^[^ ]*src/hotstuff/[^ ]*:$' "${d[0]}" | sed 's/:$//; s/^/  /' | sort
  echo "HotStuff module names in the .rlib:  $names"
  echo "ed25519-dalek libraries built:       $dalek"
  if [[ $target == "$wasm" ]]; then
    echo "module names in the final .wasm:     $(grep -ao '8hotstuff[0-9]*[a-z_]*' \
      "$dir/$target/release/mistlib_consensus_wasm.wasm" | wc -l) (not used: the .wasm cannot tell the builds apart)"
  fi

  ((sources == 0 && names == 0 && dalek == 0)) && verdict=absent
  ((sources > 0 && names > 0 && dalek > 0)) && verdict=present
  echo "-> HotStuff engine: $verdict"
  if [[ $config == default ]]; then [[ $verdict == absent ]]; else [[ $verdict == present ]]; fi
}

check() {
  local config=$1 code=0 native_pid wasm_pid
  header
  artifacts "$config" mistlib-consensus-native "$native" >"$tmp/$config-native.out" 2>&1 &
  native_pid=$!
  artifacts "$config" mistlib-consensus-wasm "$wasm" >"$tmp/$config-wasm.out" 2>&1 &
  wasm_pid=$!
  if [[ $config == default ]]; then trees || code=1; fi
  wait "$native_pid" || code=1
  wait "$wasm_pid" || code=1
  cat "$tmp/$config-native.out" "$tmp/$config-wasm.out"
  printf '\n'
  if ((code)); then echo "result: FAILED"; else echo "result: ok"; fi
  return "$code"
}

failed=0
check default >"$tmp/default.log" 2>&1 &
default_pid=$!
check hotstuff >"$tmp/hotstuff.log" 2>&1 &
hotstuff_pid=$!
wait "$default_pid" || failed=1
wait "$hotstuff_pid" || failed=1
for config in default hotstuff; do
  clean <"$tmp/$config.log" >"$out/$config.log" || failed=1
  echo "$config: $(tail -n 1 "$out/$config.log")"
done
exit $failed
