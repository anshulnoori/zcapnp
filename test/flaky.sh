#!/usr/bin/env bash
# Runs the RPC tests many times, in Debug and ReleaseSafe, to find tests
# whose result depends on timing. Every test runs on both drivers.
#
#   test/flaky.sh [RUNS] [FUZZ_RUNS]
#
# RUNS (default 500) counts runs of every test but the fuzzer, whose 200
# seeds take about two minutes a run: it runs FUZZ_RUNS times (default 5).
# Needs the generated test code from test/run.sh in test/gen. Stops at the
# first failure and prints its output.
set -euo pipefail
cd "$(dirname "$0")/.."
runs=${1:-500}
fuzz_runs=${2:-5}
fuzz='fuzz: random rpc.capnp messages'
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT

# One include filter per test but the fuzzer.
filters=()
while IFS= read -r name; do
  [[ $name == "$fuzz" ]] || filters+=(--test-filter "$name")
done < <(sed -n 's/^test "\(.*\)" {$/\1/p' test/rpc.zig)

build() {
  zig test "$@" --test-no-exec --dep capnp --dep test_schema -Mroot=test/rpc.zig \
    --dep capnp -Mtest_schema=test/gen/test.capnp.zig -Mcapnp=src/capnp.zig
}

repeat() {
  local bin=$1 count=$2 label=$3
  for i in $(seq 1 "$count"); do
    if ! timeout 300 "$bin" >"$tmp/out" 2>&1; then
      echo "$label: failed on run $i of $count"
      cat "$tmp/out"
      exit 1
    fi
  done
  echo "$label: $count runs passed"
}

for mode in Debug ReleaseSafe; do
  build -O"$mode" "${filters[@]}" -femit-bin="$tmp/rpc-$mode"
  build -O"$mode" --test-filter "$fuzz" -femit-bin="$tmp/fuzz-$mode"
  repeat "$tmp/rpc-$mode" "$runs" "$mode, $((${#filters[@]} / 2)) tests"
  repeat "$tmp/fuzz-$mode" "$fuzz_runs" "$mode, fuzzer"
done
