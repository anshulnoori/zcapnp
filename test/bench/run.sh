#!/usr/bin/env bash
# Benchmarks zcapnp's RPC against the C++ reference over loopback TCP and a
# Unix socket: round-trip latency, call rate with many calls in flight,
# large-payload throughput, and CPU time and syscalls per call.
#
#   nix develop .#bench -c test/bench/run.sh [REPEATS] [OUT_DIR]
#
# The bench shell puts zig, capnp, perf, strace, and bench-cpp (the C++ peer,
# built -O2) on PATH. Every run is pinned to CPU 0 with taskset. The summary
# gives the median of REPEATS runs (default 5) with the minimum and maximum.
# Raise RLIMIT_MEMLOCK first (ulimit -l) for the io_uring driver to register
# its buffers; the summary says whether it did. BENCH_TIMEOUT caps each client
# run in seconds (default 300).
set -euo pipefail
cd "$(dirname "$0")/../.."
repeats=${1:-5}
out=${2:-$(mktemp -d)}
mkdir -p "$out"
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT

inc=$(dirname "$(dirname "$(command -v capnp)")")/include
zig build-exe --dep capnp -Mcapnpc-zig=src/capnpc-zig/main.zig -Mcapnp=src/capnp.zig \
  -femit-bin="$tmp/capnpc-zig"
capnp compile -I"$inc" --src-prefix=test/bench -o"$tmp/capnpc-zig:$tmp" test/bench/bench.capnp
zig build-exe -OReleaseFast --dep capnp --dep bench -Mroot=test/bench/bench.zig \
  --dep capnp -Mbench="$tmp/bench.capnp.zig" -Mcapnp=src/capnp.zig -femit-bin="$tmp/bench-zig"

cpp=$(command -v bench-cpp)
zig=$tmp/bench-zig
pin="taskset -c 0"

# The peers: name, then the command each side runs before its arguments.
peers=("c++|$cpp" "zig-std.Io|$zig" "zig-uring|$zig --uring")
# The workloads: name, the client's arguments, and whether slots must be large.
workloads=(
  "latency|latency 20000|"
  "rate-64|rate 64 100000|"
  "rate-256|rate 256 100000|"
  "payload-64KiB|payload 65536 4 4000|--large"
  "payload-1MiB|payload 1048576 4 300|--large"
)

# serve CMD ADDRESS: starts a server, sets $server_pid and $address.
serve() {
  local log=$tmp/server.log
  $pin $1 "$2" >"$log" 2>&1 &
  server_pid=$!
  for _ in $(seq 1 200); do
    grep -q Listening "$log" && break
    sleep 0.05
  done
  grep -q Listening "$log" || {
    cat "$log"
    return 1
  }
  address=$2
  if [ "${2%:0}" != "$2" ]; then
    address="${2%:0}:$(sed -n 's/^Listening on port \([0-9]*\).*/\1/p' "$log")"
  fi
}

stop() {
  kill "$server_pid" 2>/dev/null || true
  wait "$server_pid" 2>/dev/null || true
}

# The server's CPU time so far, in clock ticks.
ticks() {
  awk '{print $14 + $15}' "/proc/$1/stat"
}

results=$out/results.txt
: >"$results"
{
  echo "kernel $(uname -r)"
  echo "cpus $(nproc) ($(grep -m1 'model name' /proc/cpuinfo | cut -d: -f2 | sed 's/^ //'))"
  echo "memlock_kib $(ulimit -l)"
  echo "repeats $repeats"
} | tee "$out/machine.txt"

for transport in tcp unix; do
  for peer in "${peers[@]}"; do
    name=${peer%%|*}
    cmd=${peer#*|}
    for workload in "${workloads[@]}"; do
      IFS='|' read -r wname wargs wflag <<<"$workload"
      for run in $(seq 1 "$repeats"); do
        if [ "$transport" = tcp ]; then where=127.0.0.1:0; else where=unix:$tmp/sock; fi
        rm -f "$tmp/sock"
        serve "$cmd server $wflag" "$where"
        before=$(ticks "$server_pid")
        start_client=$(date +%s%N)
        # shellcheck disable=SC2086
        if ! command time -f "client_cpu_s=%U+%S" -o "$tmp/time.txt" \
          timeout "${BENCH_TIMEOUT:-300}" $pin $cmd client $wflag "$address" $wargs \
          >"$tmp/line.txt" 2>&1; then
          echo "FAIL $transport $name $wname run $run" >&2
          cat "$tmp/line.txt" >&2
          stop
          continue
        fi
        line=$(cat "$tmp/line.txt")
        end_client=$(date +%s%N)
        after=$(ticks "$server_pid")
        stop
        client_cpu=$(sed -n 's/^client_cpu_s=\(.*\)/\1/p' "$tmp/time.txt" | bc -l)
        server_cpu=$(echo "($after - $before) / $(getconf CLK_TCK)" | bc -l)
        wall=$(echo "($end_client - $start_client) / 1000000000" | bc -l)
        echo "$transport $name $wname run=$run $(echo "$line" | tr '\n' ' ')" \
          "client_cpu_s=$client_cpu server_cpu_s=$server_cpu wall_s=$wall" | tee -a "$results"
      done
    done
  done
done

# Syscalls per call: one shorter run of each peer at 64 calls in flight,
# with strace counting both sides.
if command -v strace >/dev/null; then
  for peer in "${peers[@]}"; do
    name=${peer%%|*}
    cmd=${peer#*|}
    rm -f "$tmp/sock"
    serve "strace -f -c -o $tmp/server.strace $cmd server" unix:"$tmp/sock"
    # shellcheck disable=SC2086
    $pin strace -f -c -o "$tmp/client.strace" $cmd client "$address" rate 64 20000 >/dev/null
    kill -INT "$server_pid" 2>/dev/null || true
    wait "$server_pid" 2>/dev/null || true
    for side in client server; do
      total=$(awk '$NF == "total" {print $4}' "$tmp/$side.strace")
      echo "syscalls unix $name $side calls=21000 syscalls=$total" | tee -a "$results"
    done
  done
fi

test/bench/summarize.sh "$results" | tee "$out/summary.md"
echo "results in $out"
