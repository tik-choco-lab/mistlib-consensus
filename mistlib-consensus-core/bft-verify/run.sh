#!/usr/bin/env bash
# Runs the checks of the `bft` engine and keeps one log per group, each with
# the exact commands, their output and exit codes. See docs/bft-verification.ja.md.
#   mistlib-consensus-core/bft-verify/run.sh OUTPUT_DIR [GROUP...]
# Groups: default bft all-features lint model deep browser faults. Without a
# list, all of them run. `deep` needs about 5 GB of memory, `browser` needs
# wasm-pack and Firefox. `faults` edits a copy of the sources, never this tree.
set -uo pipefail
out=$(mkdir -p "${1:?usage: run.sh OUTPUT_DIR [GROUP...]}" && cd "$1" && pwd) || exit 2
shift
groups=("$@")
((${#groups[@]})) || groups=(default bft all-features lint model deep browser faults)
cd "$(dirname "$0")/../.." || exit 2
root=$PWD
patches=$root/mistlib-consensus-core/bft-verify/faults
tmp=$(mktemp -d) || exit 2
trap 'rm -rf "$tmp"' EXIT
export CARGO_TERM_COLOR=never
failed=0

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
  local start=$SECONDS code
  printf '\n$ %s\n' "$*"
  "$@" 2>&1
  code=$?
  echo "[exit $code, $((SECONDS - start)) s]"
  return "$code"
}

default() {
  run cargo build --workspace --locked && run cargo test --workspace --locked
}

bft() {
  run cargo test --workspace --locked --features bft &&
    run cargo run --locked -p mistlib-consensus-core --features bft --example bft_first_commit
}

all-features() { run cargo test --workspace --locked --all-features; }

lint() {
  local code=0 features
  run cargo fmt --all -- --check || code=1
  for features in default bft hotstuff all; do
    case $features in
    default) set -- ;;
    all) set -- --all-features ;;
    *) set -- --features "$features" ;;
    esac
    run cargo clippy --workspace --all-targets --locked "$@" -- -D warnings || code=1
  done
  run cargo clippy -p mistlib-consensus-wasm --all-targets --target wasm32-unknown-unknown \
    --locked --features bft -- -D warnings || code=1
  return "$code"
}

model() {
  run cargo test --locked -p mistlib-consensus-core --features bft --lib model_tests:: -- \
    --nocapture --test-threads 1
}

deep() (
  # Compile first: the limit is meant for the search only.
  run cargo test --release --locked -p mistlib-consensus-core --features bft --lib --no-run || exit 1
  run ulimit -v 12000000 || exit 1
  run cargo test --release --locked -p mistlib-consensus-core --features bft --lib \
    model_tests::deep -- --ignored --nocapture --test-threads 1
)

browser() {
  run wasm-pack test --headless --firefox mistlib-consensus-wasm --features bft --test bft_browser
}

# Copies the sources, puts in one mistake and runs the tests on the copy.
# Without a patch the tests have to pass, with one they have to fail.
check_copy() {
  local name=$1 patch=${2:-} log=$tmp/$1.log tests
  tests=(cargo test --locked -p mistlib-consensus-core --features bft --lib --test bft_sim --no-fail-fast)
  mkdir "$tmp/$name" && tar -xf "$tmp/src.tar" -C "$tmp/$name" && cd "$tmp/$name" || return 1
  # Copies must not share this: cargo would take one copy's build for another's.
  export CARGO_TARGET_DIR=$tmp/$name/target CARGO_BUILD_JOBS=8
  echo
  if [[ -n $patch ]]; then
    echo "== $name (must fail)"
    run patch -p1 -i "$patch" || return 1
  else
    echo "== $name (must pass)"
  fi
  if ! run "${tests[@]}" --no-run >"$log"; then
    cat "$log"
    echo "-> DOES NOT COMPILE"
    return 1
  fi
  run timeout 300 "${tests[@]}" >"$log"
  grep -E '^\$|^test .*FAILED|^test result|^\[exit' "$log"
  if [[ -z $patch ]]; then
    grep -q '^\[exit 0,' "$log"
  elif grep -q '^test .*FAILED' "$log"; then
    echo "-> detected"
  else
    echo "-> NOT DETECTED"
    return 1
  fi
}

# Shows that the tests notice deliberate mistakes in the engine.
faults() {
  local name names=(unchanged) code=0
  git ls-files -z --cached --others --exclude-standard | tar --null -T - -cf "$tmp/src.tar" || return 1
  for name in "$patches"/*.patch; do names+=("$(basename "$name" .patch)"); done
  for name in "${names[@]}"; do
    while (($(jobs -rp | wc -l) >= 4)); do wait -n; done
    (
      patch=$patches/$name.patch
      [[ $name == unchanged ]] && patch=
      check_copy "$name" "$patch" >"$tmp/$name.out" 2>&1
      echo $? >"$tmp/$name.code"
      rm -rf "${tmp:?}/$name"
    ) &
  done
  wait
  for name in "${names[@]}"; do
    cat "$tmp/$name.out"
    [[ $(<"$tmp/$name.code") == 0 ]] || code=1
  done
  return "$code"
}

for group in "${groups[@]}"; do
  case $group in
  default | bft | all-features | lint | model | deep | browser | faults) ;;
  *) echo "unknown group: $group" >&2 && exit 2 ;;
  esac
  if (header && "$group") > >(clean >"$out/$group.log") 2>&1; then
    echo "$group: ok"
  else
    echo "$group: FAILED, see $group.log"
    failed=1
  fi
done
wait
exit $failed
